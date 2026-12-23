#!/usr/bin/env python3
"""
Idempotent HW01 source initializer for Docker Compose:
1. Waits for all 4 PostgreSQL databases (via HAProxy RW) and Patroni cluster.
2. Ensures dedicated `debezium` replication role, grants, and publications exist.
3. Runs scripts/seed.py deterministically with HW01_SEED (skips if already seeded).
4. Prints row counts summary for quick verification.
"""

import json
import os
import subprocess
import sys
import time
import urllib.request
import psycopg2


DATABASES = {
    "crm": "crm_service_db",
    "catalog": "catalog_service_db",
    "pos": "pos_service_db",
    "wms": "wms_service_db",
}

ROW_CHECKS = {
    "crm": ["customer", "consent"],
    "catalog": ["sku", "inn", "sku_inn", "price", "sku_history"],
    "pos": ["pharmacy", "receipt", "receipt_line", "payment"],
    "wms": ["supplier", "distribution_center", "batch", "purchase_line", "movement"],
}


def wait_for_pg_and_patroni(admin_host: str, admin_port: int, patroni_api: str, expected_members: int, timeout: int = 180):
    start = time.time()
    print(f"[hw01-init] Waiting for PostgreSQL databases on {admin_host}:{admin_port}...")
    for service, dbname in DATABASES.items():
        dsn = f"postgresql://postgres:postgres@{admin_host}:{admin_port}/{dbname}"
        while True:
            try:
                conn = psycopg2.connect(dsn, connect_timeout=3)
                with conn.cursor() as cur:
                    cur.execute("SELECT pg_is_in_recovery()")
                    in_recovery = cur.fetchone()[0]
                conn.close()
                if not in_recovery:
                    print(f"  [ok] {service} ({dbname}) primary ready")
                    break
            except Exception as exc:
                if time.time() - start >= timeout:
                    print(f"[hw01-init] Timeout waiting for {dbname}: {exc}", file=sys.stderr)
                    sys.exit(1)
            time.sleep(2)

    if patroni_api:
        url = patroni_api.rstrip("/") + "/cluster"
        print(f"[hw01-init] Waiting for Patroni cluster ({expected_members} running members) at {url}...")
        while True:
            try:
                with urllib.request.urlopen(url, timeout=3) as resp:
                    data = json.loads(resp.read().decode())
                members = data.get("members", [])
                running = [m for m in members if m.get("state") in ("running", "streaming")]
                if len(members) >= expected_members and len(running) == len(members):
                    print(f"  [ok] Patroni cluster ready ({len(running)}/{len(members)} running)")
                    break
            except Exception as exc:
                if time.time() - start >= timeout:
                    print(f"[hw01-init] Timeout waiting for Patroni API: {exc}", file=sys.stderr)
                    sys.exit(1)
            time.sleep(2)


def ensure_debezium_role_and_publications(admin_host: str, admin_port: int, dbz_user: str, dbz_password: str):
    print(f"[hw01-init] Ensuring replication role '{dbz_user}' and publications...")
    conn = psycopg2.connect(f"postgresql://postgres:postgres@{admin_host}:{admin_port}/postgres")
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (dbz_user,))
        if not cur.fetchone():
            cur.execute(
                f"CREATE ROLE {dbz_user} WITH LOGIN REPLICATION PASSWORD %s",
                (dbz_password,),
            )
            print(f"  [created] role {dbz_user}")
        else:
            print(f"  [ok] role {dbz_user} already exists")
    conn.close()

    for service, dbname in DATABASES.items():
        conn = psycopg2.connect(f"postgresql://postgres:postgres@{admin_host}:{admin_port}/{dbname}")
        conn.autocommit = True
        pub_name = f"{service}_pub"
        with conn.cursor() as cur:
            cur.execute(f"GRANT CONNECT ON DATABASE {dbname} TO {dbz_user}")
            cur.execute(f"GRANT USAGE ON SCHEMA public TO {dbz_user}")
            cur.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA public TO {dbz_user}")
            cur.execute(f"ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO {dbz_user}")
            cur.execute("SELECT 1 FROM pg_publication WHERE pubname = %s", (pub_name,))
            if not cur.fetchone():
                cur.execute(f'CREATE PUBLICATION "{pub_name}" FOR ALL TABLES')
                print(f"  [created] publication {pub_name} on {dbname}")
            else:
                print(f"  [ok] publication {pub_name} exists on {dbname}")
        conn.close()


def run_seed(seed_value: str):
    print(f"[hw01-init] Running seed.py --seed {seed_value}...")
    script_dir = os.path.dirname(os.path.abspath(__file__))
    seed_script = os.path.join(script_dir, "seed.py")
    res = subprocess.run([sys.executable, seed_script, "--seed", str(seed_value)], check=False)
    if res.returncode != 0:
        print(f"[hw01-init] seed.py failed with exit code {res.returncode}", file=sys.stderr)
        sys.exit(res.returncode)


def print_row_counts(admin_host: str, admin_port: int):
    print("[hw01-init] Source row counts summary:")
    for service, tables in ROW_CHECKS.items():
        dbname = DATABASES[service]
        conn = psycopg2.connect(f"postgresql://checker:checker@{admin_host}:{admin_port}/{dbname}")
        with conn.cursor() as cur:
            counts = []
            for t in tables:
                cur.execute(f"SELECT count(*) FROM public.{t}")
                counts.append(f"{t}={cur.fetchone()[0]}")
        conn.close()
        print(f"  {service}: " + ", ".join(counts))


def main():
    admin_host = os.getenv("PG_HOST", "haproxy")
    admin_port = int(os.getenv("PG_PORT", "5000"))
    patroni_api = os.getenv("PATRONI_API", "http://patroni1:8008")
    expected_members = int(os.getenv("PATRONI_EXPECTED_MEMBERS", "3"))
    seed_value = os.getenv("HW01_SEED", "42")
    dbz_user = os.getenv("DEBEZIUM_PG_USER", "debezium")
    dbz_password = os.getenv("DEBEZIUM_PG_PASSWORD", "debezium")

    wait_for_pg_and_patroni(admin_host, admin_port, patroni_api, expected_members)
    ensure_debezium_role_and_publications(admin_host, admin_port, dbz_user, dbz_password)
    run_seed(seed_value)
    print_row_counts(admin_host, admin_port)
    print("[hw01-init] HW01 source initialization completed successfully!")


if __name__ == "__main__":
    main()
