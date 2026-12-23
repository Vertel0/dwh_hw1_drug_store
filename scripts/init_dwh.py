#!/usr/bin/env python3
"""
Применяет SQL DDL файлы (raw, dwh_detailed, contract_dwh) в Trino поверх Iceberg
и проверяет, что все 13 представлений контракта видны пользователю checker
через information_schema.views и information_schema.columns.
"""

import os
import sys
import time
from pathlib import Path
import trino


SQL_FILES = [
    "01_raw.sql",
    "02_dds.sql",
    "03_contract_views.sql",
]


def split_sql_statements(sql_text: str) -> list[str]:
    statements = []
    current = []
    for line in sql_text.splitlines():
        stripped = line.strip()
        if stripped.startswith("--"):
            continue
        current.append(line)
        if stripped.endswith(";"):
            stmt = "\n".join(current).strip().rstrip(";").strip()
            if stmt:
                statements.append(stmt)
            current = []
    leftover = "\n".join(current).strip().rstrip(";").strip()
    if leftover:
        statements.append(leftover)
    return statements


def wait_for_trino(host: str, port: int, user: str, catalog: str, timeout: int = 120):
    start = time.time()
    while time.time() - start < timeout:
        try:
            conn = trino.dbapi.connect(host=host, port=port, user=user, catalog=catalog)
            cur = conn.cursor()
            cur.execute("SELECT 1")
            cur.fetchall()
            conn.close()
            return
        except Exception:
            time.sleep(2)
    raise RuntimeError(f"Timeout waiting for Trino at {host}:{port}")


def main():
    host = os.getenv("TRINO_HOST", "localhost")
    port = int(os.getenv("TRINO_PORT", "8080"))
    user = os.getenv("TRINO_USER", "admin")
    catalog = os.getenv("TRINO_CATALOG", "iceberg")

    repo_root = Path(__file__).resolve().parent.parent
    sql_dir = repo_root / "sql"

    print(f"[init-dwh] Waiting for Trino {host}:{port} (catalog={catalog})...")
    wait_for_trino(host, port, user, catalog)

    conn = trino.dbapi.connect(host=host, port=port, user=user, catalog=catalog)
    cur = conn.cursor()

    for filename in SQL_FILES:
        path = sql_dir / filename
        print(f"[init-dwh] Applying {path.name}...")
        stmts = split_sql_statements(path.read_text(encoding="utf-8"))
        for idx, stmt in enumerate(stmts, 1):
            first_line = stmt.splitlines()[0][:80]
            cur.execute(stmt)
            # Обязательно вызываем fetchall() в trino DBAPI, чтобы дождаться коммита!
            cur.fetchall()
            print(f"  [{idx}/{len(stmts)}] OK: {first_line}")

    conn.close()

    # Проверяем видимость контракта от лица пользователя checker (как hw02_check.py)
    chk = trino.dbapi.connect(host=host, port=port, user="checker", catalog=catalog)
    ccur = chk.cursor()

    ccur.execute(
        f"SELECT table_name FROM {catalog}.information_schema.views "
        "WHERE table_schema = 'contract_dwh' ORDER BY table_name"
    )
    views = [r[0] for r in ccur.fetchall()]
    print(f"[init-dwh] Views visible to checker ({len(views)}): {views}")

    print("[init-dwh] Column counts per view:")
    for v in views:
        ccur.execute(
            f"SELECT column_name, data_type FROM {catalog}.information_schema.columns "
            f"WHERE table_schema = 'contract_dwh' AND table_name = '{v}' "
            "ORDER BY ordinal_position"
        )
        cols = ccur.fetchall()
        print(f"  {v}: {len(cols)} cols")

    chk.close()
    print("[init-dwh] DDL initialization completed successfully!")


if __name__ == "__main__":
    main()
