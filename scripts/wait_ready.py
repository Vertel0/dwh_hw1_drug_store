#!/usr/bin/env python3
import sys
import time
from pathlib import Path
import yaml
import psycopg2

def wait_for_databases(timeout=90):
    repo_root = Path(__file__).resolve().parent.parent
    sub_path = repo_root / "hw01_submission.yaml"
    
    dsns = []
    if sub_path.exists():
        with open(sub_path, "r", encoding="utf-8") as f:
            sub = yaml.safe_load(f)
        master = (sub.get("connections") or {}).get("master") or {}
        for name, dsn in master.items():
            dsns.append((name, dsn))
    
    if not dsns:
        dsns = [
            ("crm", "postgresql://checker:checker@localhost:5000/crm_service_db"),
            ("catalog", "postgresql://checker:checker@localhost:5000/catalog_service_db"),
            ("pos", "postgresql://checker:checker@localhost:5000/pos_service_db"),
            ("wms", "postgresql://checker:checker@localhost:5000/wms_service_db"),
        ]

    start = time.time()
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
    print("All databases are ready!")

if __name__ == "__main__":
    wait_for_databases()
