#!/usr/bin/env python3
import json
import sys
import time
import urllib.request
from pathlib import Path
import yaml
import psycopg2


def wait_for_databases(timeout=180):
    repo_root = Path(__file__).resolve().parent.parent
    sub_path = repo_root / "hw01_submission.yaml"

    sub = {}
    if sub_path.exists():
        with open(sub_path, "r", encoding="utf-8") as f:
            sub = yaml.safe_load(f) or {}

    conns = sub.get("connections") or {}
    master = conns.get("master") or {}
    replica = conns.get("replica") or {}
    ha = sub.get("ha") or {}

    dsns = [(f"master.{name}", dsn) for name, dsn in master.items()]
    if not dsns:
        dsns = [
            ("master.crm", "postgresql://checker:checker@localhost:5000/crm_service_db"),
            ("master.catalog", "postgresql://checker:checker@localhost:5000/catalog_service_db"),
            ("master.pos", "postgresql://checker:checker@localhost:5000/pos_service_db"),
            ("master.wms", "postgresql://checker:checker@localhost:5000/wms_service_db"),
        ]

    start = time.time()

    # 1. Wait for all master databases via HAProxy RW
    for name, dsn in dsns:
        connected = False
        while time.time() - start < timeout:
            try:
                conn = psycopg2.connect(dsn, connect_timeout=3)
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
                conn.close()
                connected = True
                break
            except Exception:
                time.sleep(1)
        if not connected:
            print(f"Error: Timeout waiting for {name} ({dsn})", file=sys.stderr)
            sys.exit(1)

    # 2. Wait for all Patroni members to reach running/streaming state
    patroni_api = ha.get("patroni_api")
    expected_members = int(ha.get("expected_members", 3))
    if patroni_api:
        cluster_ready = False
        url = patroni_api.rstrip("/") + "/cluster"
        while time.time() - start < timeout:
            try:
                with urllib.request.urlopen(url, timeout=3) as resp:
                    data = json.loads(resp.read().decode())
                members = data.get("members", [])
                running = [m for m in members if m.get("state") in ("running", "streaming")]
                if len(members) >= expected_members and len(running) == len(members):
                    cluster_ready = True
                    break
            except Exception:
                pass
            time.sleep(2)
        if not cluster_ready:
            print(f"Error: Timeout waiting for Patroni cluster ({expected_members} running members)", file=sys.stderr)
            sys.exit(1)

    # 3. Wait for HAProxy RO (replicas) and PgBouncer pooler
    extra_dsns = []
    if replica.get("pos"):
        extra_dsns.append(("replica.pos", replica["pos"]))
    if ha.get("pooler_dsn"):
        extra_dsns.append(("pooler", ha["pooler_dsn"]))

    for name, dsn in extra_dsns:
        connected = False
        while time.time() - start < timeout:
            try:
                conn = psycopg2.connect(dsn, connect_timeout=3)
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
                conn.close()
                connected = True
                break
            except Exception:
                time.sleep(1)
        if not connected:
            print(f"Error: Timeout waiting for {name} ({dsn})", file=sys.stderr)
            sys.exit(1)

    print("All databases, replicas, and pooler are ready!")


if __name__ == "__main__":
    wait_for_databases()
