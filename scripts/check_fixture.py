#!/usr/bin/env python3
"""
Генератор тестовых фикстур для авточекера ДЗ №2 (scripts/check_fixture.py).

Интерфейс (по checker_protocol.md):
  check_fixture.py delta   <- JSON {"batch_id": "..."}
  check_fixture.py history <- JSON {"batch_id": "...", "keys": {...}, "sku_name": "..."}
  check_fixture.py privacy <- JSON {"batch_id": "...", "keys": {...}}

Пишет ТОЛЬКО в 4 базы PostgreSQL ДЗ №1 (с соблюдением всех триггеров I3, I8, I10, I11, I12, P2).
Логи -> stderr, ровно один JSON-объект -> stdout.
"""

import hashlib
import json
import os
import sys
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import psycopg2


def get_dsn(service: str, dbname: str) -> str:
    env_name = f"HW02_{service.upper()}_WRITE_DSN"
    return os.getenv(env_name, f"postgresql://app:app@localhost:5000/{dbname}")


def short_suffix(batch_id: str) -> str:
    return hashlib.sha1(batch_id.encode("utf-8")).hexdigest()[:8].upper()


def log(msg: str):
    print(f"[check-fixture] {msg}", file=sys.stderr, flush=True)


def run_delta(params: dict) -> dict:
    batch_id = params["batch_id"]
    sfx = short_suffix(batch_id)
    now_utc = datetime.now(timezone.utc).replace(microsecond=0)
    today = now_utc.date()

    customer_bk = f"CUST-CHK-{sfx}"
    sku_bk = f"SKU-CHK-{sfx}"
    batch_bk = f"BATCH-CHK-{sfx}"
    series_no = f"SCHK-{sfx}"
    purchase_bk = f"PO-CHK-{sfx}"
    movement_bk = f"MOV-CHK-{sfx}"
    receipt_bk = f"RCPT-CHK-{sfx}"

    price_val = Decimal("199.90")
    qty_val = Decimal("1.000")
    cost_unit = Decimal("120.00")
    cost_line = Decimal("1200.00")
    sku_name = f"Тестовый препарат ДЗ2 {sfx}"
    mfg_date = today - timedelta(days=30)
    exp_date = today + timedelta(days=365)

    events = []

    # 1. CRM: новый клиент
    with psycopg2.connect(get_dsn("crm", "crm_service_db")) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO customer (
                    customer_bk, full_name, phone, email, birth_year, sex,
                    city, region, loyalty_level, is_deleted, registered_at, updated_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, false, %s, %s)
                RETURNING id
                """,
                (
                    customer_bk,
                    f"Тестов Клиент {sfx}",
                    "+79990001122",
                    f"chk_{sfx.lower()}@example.com",
                    1995,
                    "M",
                    "Москва",
                    "RU-MOW",
                    "silver",
                    now_utc,
                    now_utc,
                ),
            )
            cust_id = cur.fetchone()[0]
        conn.commit()
    events.append({"topic": "crm.public.customer", "key": {"id": int(cust_id)}, "op": "c"})
    log(f"Created customer {customer_bk} (id={cust_id})")

    # 2. Catalog: новый SKU + открытая цена
    with psycopg2.connect(get_dsn("catalog", "catalog_service_db")) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO sku (
                    sku, sku_name, manufacturer_name, drug_form, category,
                    is_rx, is_vital, pack_qty, is_active, is_deleted, created_at, updated_at
                ) VALUES (%s, %s, %s, %s, %s, false, false, %s, true, false, %s, %s)
                RETURNING id
                """,
                (
                    sku_bk,
                    sku_name,
                    "ТестФарм",
                    "Таблетки",
                    "otc",
                    Decimal("10.00"),
                    now_utc,
                    now_utc,
                ),
            )
            sku_id = cur.fetchone()[0]

            cur.execute(
                """
                INSERT INTO price (
                    sku_id, sku, price_scope, scope_bk, price, currency,
                    valid_from, valid_to, is_current, created_at, updated_at
                ) VALUES (%s, %s, 'chain', 'ALL', %s, 'RUB', %s, NULL, true, %s, %s)
                RETURNING id
                """,
                (
                    sku_id,
                    sku_bk,
                    price_val,
                    now_utc - timedelta(minutes=1),
                    now_utc,
                    now_utc,
                ),
            )
            price_id = cur.fetchone()[0]
        conn.commit()
    events.append({"topic": "catalog.public.sku", "key": {"id": int(sku_id)}, "op": "c"})
    events.append({"topic": "catalog.public.price", "key": {"id": int(price_id)}, "op": "c"})
    log(f"Created sku {sku_bk} (id={sku_id}) and price (id={price_id})")

    # 3. WMS: партия, строка закупки, движение
    with psycopg2.connect(get_dsn("wms", "wms_service_db")) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT id, supplier_bk FROM supplier ORDER BY id LIMIT 1")
            sup_id, sup_bk = cur.fetchone()
            cur.execute("SELECT id, dc_bk FROM distribution_center ORDER BY id LIMIT 1")
            dc_id, dc_bk = cur.fetchone()

            cur.execute(
                """
                INSERT INTO batch (
                    batch_bk, sku, series_no, manufactured_date, expiry_date,
                    received_at, created_at, updated_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING id
                """,
                (batch_bk, sku_bk, series_no, mfg_date, exp_date, now_utc, now_utc, now_utc),
            )
            batch_db_id = cur.fetchone()[0]

            cur.execute(
                """
                INSERT INTO purchase_line (
                    purchase_bk, line_no, supplier_id, supplier_bk, dc_id, dc_bk,
                    sku, batch_id, batch_bk, ordered_at, received_at,
                    quantity, unit_cost, line_cost, currency, created_at, updated_at
                ) VALUES (%s, 1, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'RUB', %s, %s)
                RETURNING id
                """,
                (
                    purchase_bk,
                    sup_id,
                    sup_bk,
                    dc_id,
                    dc_bk,
                    sku_bk,
                    batch_db_id,
                    batch_bk,
                    now_utc - timedelta(days=1),
                    now_utc,
                    Decimal("10.000"),
                    cost_unit,
                    cost_line,
                    now_utc,
                    now_utc,
                ),
            )
            po_id = cur.fetchone()[0]

            cur.execute(
                """
                INSERT INTO movement (
                    movement_bk, batch_id, batch_bk, sku, movement_type,
                    src_type, src_bk, dst_type, dst_bk, qty,
                    dispatched_at, moved_at, created_at, updated_at
                ) VALUES (%s, %s, %s, %s, 'transfer', 'dc', %s, 'pharmacy', 'PH-001', %s, %s, %s, %s, %s)
                RETURNING id
                """,
                (
                    movement_bk,
                    batch_db_id,
                    batch_bk,
                    sku_bk,
                    dc_bk,
                    Decimal("5.000"),
                    now_utc - timedelta(hours=2),
                    now_utc,
                    now_utc,
                    now_utc,
                ),
            )
            mov_id = cur.fetchone()[0]
        conn.commit()
    events.append({"topic": "wms.public.batch", "key": {"id": int(batch_db_id)}, "op": "c"})
    events.append({"topic": "wms.public.purchase_line", "key": {"id": int(po_id)}, "op": "c"})
    events.append({"topic": "wms.public.movement", "key": {"id": int(mov_id)}, "op": "c"})
    log(f"Created batch {batch_bk}, purchase {purchase_bk}, movement {movement_bk}")

    # 4. POS: чек + позиция + оплата (в одной транзакции из-за deferred-триггеров I3 и I12!)
    with psycopg2.connect(get_dsn("pos", "pos_service_db")) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT p.id, p.pharmacy_bk, s.id, s.shift_bk, s.cashier_bk
                FROM pharmacy p
                JOIN cash_register cr ON cr.pharmacy_id = p.id
                JOIN shift s ON s.cash_register_id = cr.id
                WHERE p.pharmacy_bk = 'PH-001'
                ORDER BY s.id
                LIMIT 1
                """
            )
            ph_id, ph_bk, shift_id, shift_bk, cashier_bk = cur.fetchone()

            cur.execute(
                """
                INSERT INTO receipt (
                    receipt_bk, pharmacy_id, pharmacy_bk, shift_id, shift_bk, cashier_bk,
                    customer_bk, receipt_dt, doc_type, parent_receipt_id, parent_receipt_bk,
                    total_amount, discount_amount, currency, prescription_bk, created_at, updated_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'sale', NULL, NULL, %s, 0.00, 'RUB', NULL, %s, %s)
                RETURNING id
                """,
                (receipt_bk, ph_id, ph_bk, shift_id, shift_bk, cashier_bk, customer_bk, now_utc, price_val, now_utc, now_utc),
            )
            rcpt_id = cur.fetchone()[0]

            cur.execute(
                """
                INSERT INTO receipt_line (
                    receipt_id, receipt_bk, line_no, sku, batch_bk, quantity, unit_price,
                    line_discount, line_amount, is_rx_snapshot, sku_name_snapshot,
                    batch_expiry_date, prescription_bk, created_at, updated_at
                ) VALUES (%s, %s, 1, %s, %s, %s, %s, 0.00, %s, false, %s, %s, NULL, %s, %s)
                RETURNING id
                """,
                (rcpt_id, receipt_bk, sku_bk, batch_bk, qty_val, price_val, price_val, sku_name, exp_date, now_utc, now_utc),
            )
            line_id = cur.fetchone()[0]

            cur.execute(
                """
                INSERT INTO payment (
                    receipt_id, receipt_bk, payment_no, payment_method, amount, currency, created_at, updated_at
                ) VALUES (%s, %s, 1, 'card', %s, 'RUB', %s, %s)
                """,
                (rcpt_id, receipt_bk, price_val, now_utc, now_utc),
            )
        conn.commit()
    events.append({"topic": "pos.public.receipt", "key": {"id": int(rcpt_id)}, "op": "c"})
    events.append({"topic": "pos.public.receipt_line", "key": {"id": int(line_id)}, "op": "c"})
    log(f"Created receipt {receipt_bk} (id={rcpt_id}) and line (id={line_id})")

    return {
        "keys": {
            "customer_bk": customer_bk,
            "sku": sku_bk,
            "receipt_bk": receipt_bk,
            "purchase_bk": purchase_bk,
            "movement_bk": movement_bk,
        },
        "events": events,
    }


def run_history(params: dict) -> dict:
    keys = params["keys"]
    sku_bk = keys["sku"]
    new_name = params["sku_name"]
    events = []

    with psycopg2.connect(get_dsn("catalog", "catalog_service_db")) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE sku SET sku_name = %s WHERE sku = %s RETURNING id",
                (new_name, sku_bk),
            )
            row = cur.fetchone()
            if not row:
                raise RuntimeError(f"SKU {sku_bk} not found for history step")
            sku_id = row[0]

            cur.execute(
                """
                SELECT id, price_scope, scope_bk, price, currency, valid_from
                FROM price
                WHERE sku = %s AND valid_to IS NULL
                ORDER BY valid_from DESC
                LIMIT 1
                """,
                (sku_bk,),
            )
            prow = cur.fetchone()
            if not prow:
                raise RuntimeError(f"Open price for SKU {sku_bk} not found")
            old_price_id, p_scope, s_bk, old_price, currency, old_valid_from = prow

            cutover = datetime.now(timezone.utc)
            if cutover <= old_valid_from:
                cutover = old_valid_from + timedelta(seconds=1)
            new_price = old_price + Decimal("50.00")

            cur.execute(
                "UPDATE price SET valid_to = %s, is_current = false WHERE id = %s",
                (cutover, old_price_id),
            )
            cur.execute(
                """
                INSERT INTO price (
                    sku_id, sku, price_scope, scope_bk, price, currency,
                    valid_from, valid_to, is_current, created_at, updated_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, NULL, true, %s, %s)
                RETURNING id
                """,
                (sku_id, sku_bk, p_scope, s_bk, new_price, currency, cutover, cutover, cutover),
            )
            new_price_id = cur.fetchone()[0]
        conn.commit()

    events.append({"topic": "catalog.public.sku", "key": {"id": int(sku_id)}, "op": "u"})
    events.append({"topic": "catalog.public.price", "key": {"id": int(old_price_id)}, "op": "u"})
    events.append({"topic": "catalog.public.price", "key": {"id": int(new_price_id)}, "op": "c"})
    log(f"Updated SKU {sku_bk} name -> '{new_name}', closed price id={old_price_id}, opened id={new_price_id} ({new_price})")
    return {"events": events}


def run_privacy(params: dict) -> dict:
    customer_bk = params["keys"]["customer_bk"]
    with psycopg2.connect(get_dsn("crm", "crm_service_db")) as conn:
        with conn.cursor() as cur:
            # Триггер P2 автоматически обезличит full_name, phone, email и проставит anonymized_at
            cur.execute(
                "UPDATE customer SET is_deleted = true WHERE customer_bk = %s RETURNING id",
                (customer_bk,),
            )
            row = cur.fetchone()
            if not row:
                raise RuntimeError(f"Customer {customer_bk} not found for privacy step")
            cust_id = row[0]
        conn.commit()
    log(f"Soft-deleted customer {customer_bk} (id={cust_id})")
    return {
        "events": [
            {"topic": "crm.public.customer", "key": {"id": int(cust_id)}, "op": "u"}
        ]
    }


def main():
    if len(sys.argv) != 2 or sys.argv[1] not in ("delta", "history", "privacy"):
        log("Usage: check_fixture.py <delta|history|privacy>")
        sys.exit(2)
    step = sys.argv[1]
    raw_in = sys.stdin.read().strip()
    params = json.loads(raw_in) if raw_in else {}
    if step == "delta":
        out = run_delta(params)
    elif step == "history":
        out = run_history(params)
    else:
        out = run_privacy(params)
    print(json.dumps(out, ensure_ascii=False))


if __name__ == "__main__":
    main()
