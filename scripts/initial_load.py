#!/usr/bin/env python3
"""
Автоматический первичный запуск load_dds.py при `docker compose up -d`.
1. Если в dwh_detailed.meta_load_batches уже есть успешный батч — выходит сразу (идемпотентно).
2. Ждёт, пока в iceberg.raw.cdc_events доедут ВСЕ snapshot-события из Kafka (сравнение с end offsets).
3. Запускает load_dds.py (без --batch-id -> сам создаёт UUID).
4. Печатает понятный признак готовности стенда: `[initial-load] STAND READY!`.
"""

import os
import subprocess
import sys
import time
from confluent_kafka import Consumer, TopicPartition
import trino


TOPICS = [
    "crm.public.customer",
    "crm.public.consent",
    "catalog.public.sku",
    "catalog.public.inn",
    "catalog.public.sku_inn",
    "catalog.public.price",
    "catalog.public.sku_history",
    "pos.public.pharmacy",
    "pos.public.receipt",
    "pos.public.receipt_line",
    "wms.public.supplier",
    "wms.public.distribution_center",
    "wms.public.batch",
    "wms.public.purchase_line",
    "wms.public.movement",
]


def get_kafka_total(bootstrap: str) -> int:
    c = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": "hw02-initial-load-check",
            "enable.auto.commit": False,
        }
    )
    try:
        total = 0
        for t in TOPICS:
            lo, hi = c.get_watermark_offsets(TopicPartition(t, 0), timeout=5.0)
            total += max(0, hi - lo)
        return total
    finally:
        c.close()


def wait_for_snapshot_in_raw(host: str, port: int, user: str, catalog: str, bootstrap: str, timeout: int = 900):
    start = time.time()
    stable_ticks = 0
    last_kafka = -1
    print(f"[initial-load] Waiting for initial snapshot to reach {catalog}.raw.cdc_events...")
    while time.time() - start < timeout:
        try:
            kafka_total = get_kafka_total(bootstrap)
            conn = trino.dbapi.connect(host=host, port=port, user=user, catalog=catalog)
            cur = conn.cursor()
            cur.execute(f"SELECT COUNT(*) FROM {catalog}.contract_dwh.v_cdc_events")
            raw_total = int(cur.fetchone()[0])
            conn.close()
            print(f"  raw={raw_total} / kafka={kafka_total}")
            if kafka_total >= 130000 and raw_total >= kafka_total:
                print(f"  [ok] Snapshot complete in raw ({raw_total} events)")
                return
            if kafka_total > 0 and kafka_total == last_kafka and raw_total >= kafka_total:
                stable_ticks += 1
                if stable_ticks >= 2:
                    print(f"  [ok] Snapshot stabilized in raw ({raw_total} events)")
                    return
            else:
                stable_ticks = 0
            last_kafka = kafka_total
        except Exception as exc:
            print(f"  [wait] {exc}")
        time.sleep(10)
    raise RuntimeError("Timeout waiting for Kafka snapshot to drain into raw")


def main():
    host = os.getenv("TRINO_HOST", "trino")
    port = int(os.getenv("TRINO_PORT", "8080"))
    user = os.getenv("TRINO_USER", "admin")
    catalog = os.getenv("TRINO_CATALOG", "iceberg")
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")

    conn = trino.dbapi.connect(host=host, port=port, user=user, catalog=catalog)
    cur = conn.cursor()
    cur.execute(f"SELECT COUNT(*) FROM {catalog}.dwh_detailed.meta_load_batches WHERE status = 'success'")
    already_loaded = int(cur.fetchone()[0])
    conn.close()

    if already_loaded > 0:
        print(f"[initial-load] DDS already initialized ({already_loaded} successful batch(es)). Skipping.")
        print("[initial-load] STAND READY!")
        return

    wait_for_snapshot_in_raw(host, port, user, catalog, bootstrap)
    script_dir = os.path.dirname(os.path.abspath(__file__))
    res = subprocess.run([sys.executable, os.path.join(script_dir, "load_dds.py")], check=False)
    if res.returncode != 0:
        sys.exit(res.returncode)
    print("[initial-load] STAND READY!")


if __name__ == "__main__":
    main()
