#!/usr/bin/env python3
"""
Идемпотентная регистрация 4 Debezium PostgreSQL коннекторов (crm, catalog, pos, wms).
- У каждой базы свой коннектор, свой replication slot и свой topic.prefix.
- Для CRM исключены PII-поля (full_name, phone, email) на уровне Debezium.
- decimal.handling.mode=string для точных DECIMAL без base64.
- tombstones.on.delete=false, чтобы не засорять raw tombstone-сообщениями.
"""

import json
import os
import sys
import time
import urllib.error
import urllib.request


def build_connectors(pg_host: str, pg_port: str, pg_user: str, pg_password: str) -> dict[str, dict]:
    common = {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "tasks.max": "1",
        "plugin.name": "pgoutput",
        "database.hostname": pg_host,
        "database.port": pg_port,
        "database.user": pg_user,
        "database.password": pg_password,
        "publication.autocreate.mode": "disabled",
        "snapshot.mode": "initial",
        "decimal.handling.mode": "string",
        "tombstones.on.delete": "false",
        "schema.history.internal.skip.unparseable.ddl": "true",
        "key.converter": "org.apache.kafka.connect.json.JsonConverter",
        "key.converter.schemas.enable": "false",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter.schemas.enable": "false",
    }
    return {
        "crm-connector": {
            **common,
            "database.dbname": "crm_service_db",
            "topic.prefix": "crm",
            "slot.name": "debezium_crm_slot",
            "publication.name": "crm_pub",
            "table.include.list": "public.customer,public.consent",
            "column.exclude.list": "public.customer.full_name,public.customer.phone,public.customer.email",
        },
        "catalog-connector": {
            **common,
            "database.dbname": "catalog_service_db",
            "topic.prefix": "catalog",
            "slot.name": "debezium_catalog_slot",
            "publication.name": "catalog_pub",
            "table.include.list": "public.sku,public.inn,public.sku_inn,public.price,public.sku_history",
        },
        "pos-connector": {
            **common,
            "database.dbname": "pos_service_db",
            "topic.prefix": "pos",
            "slot.name": "debezium_pos_slot",
            "publication.name": "pos_pub",
            "table.include.list": "public.pharmacy,public.receipt,public.receipt_line",
        },
        "wms-connector": {
            **common,
            "database.dbname": "wms_service_db",
            "topic.prefix": "wms",
            "slot.name": "debezium_wms_slot",
            "publication.name": "wms_pub",
            "table.include.list": "public.supplier,public.distribution_center,public.batch,public.purchase_line,public.movement",
        },
    }


def http_json(url: str, method: str = "GET", payload: dict | None = None):
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json", "Accept": "application/json"}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=15) as resp:
        body = resp.read().decode("utf-8")
        return json.loads(body) if body else {}


def wait_for_connect(connect_url: str, timeout: int = 180):
    start = time.time()
    print(f"[debezium-init] Waiting for Kafka Connect at {connect_url}...")
    while time.time() - start < timeout:
        try:
            http_json(f"{connect_url}/connectors")
            print("  [ok] Kafka Connect REST API is ready")
            return
        except Exception:
            time.sleep(3)
    raise RuntimeError(f"Timeout waiting for Kafka Connect at {connect_url}")


def register_and_wait(connect_url: str, name: str, config: dict, timeout: int = 120):
    put_url = f"{connect_url}/connectors/{name}/config"
    http_json(put_url, method="PUT", payload=config)
    print(f"  [put] {name} registered")

    status_url = f"{connect_url}/connectors/{name}/status"
    start = time.time()
    while time.time() - start < timeout:
        try:
            st = http_json(status_url)
            c_state = (st.get("connector") or {}).get("state")
            tasks = st.get("tasks") or []
            if c_state == "RUNNING" and tasks and all(t.get("state") == "RUNNING" for t in tasks):
                print(f"  [ok] {name} RUNNING ({len(tasks)} task)")
                return
            if c_state == "FAILED" or any(t.get("state") == "FAILED" for t in tasks):
                raise RuntimeError(f"Connector {name} failed: {json.dumps(st, ensure_ascii=False)}")
        except urllib.error.HTTPError:
            pass
        time.sleep(2)
    raise RuntimeError(f"Timeout waiting for connector {name} to reach RUNNING")


def main():
    connect_url = os.getenv("DEBEZIUM_URL", "http://debezium:8083").rstrip("/")
    pg_host = os.getenv("PG_HOST", "postgres")
    pg_port = os.getenv("PG_PORT", "5432")
    pg_user = os.getenv("DEBEZIUM_PG_USER", "debezium")
    pg_password = os.getenv("DEBEZIUM_PG_PASSWORD", "debezium")

    wait_for_connect(connect_url)
    connectors = build_connectors(pg_host, pg_port, pg_user, pg_password)
    for name, cfg in connectors.items():
        register_and_wait(connect_url, name, cfg)

    print("[debezium-init] All 4 Debezium connectors are RUNNING!")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"[debezium-init] ERROR: {exc}", file=sys.stderr)
        sys.exit(1)
