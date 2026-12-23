#!/usr/bin/env python3
"""
scripts/seed.py - Deterministic Data Generator for HW01
Generates compliant, realistic synthetic data for CRM, Catalog, POS, and WMS.
Supports --seed N (deterministic) and --receipts M (delta generation).
"""

import argparse
import os
import random
import sys
from datetime import datetime, timedelta, timezone, date
from decimal import Decimal, ROUND_HALF_UP
import psycopg2
from psycopg2.extras import execute_values

import yaml
from pathlib import Path

def _load_db_config():
    env_map = {
        "crm": os.getenv("HW02_CRM_WRITE_DSN"),
        "catalog": os.getenv("HW02_CATALOG_WRITE_DSN"),
        "pos": os.getenv("HW02_POS_WRITE_DSN"),
        "wms": os.getenv("HW02_WMS_WRITE_DSN"),
    }
    if all(env_map.values()):
        return env_map

    sub_path = Path(__file__).resolve().parent.parent / "hw01_submission.yaml"
    if sub_path.exists():
        try:
            with open(sub_path, "r", encoding="utf-8") as f:
                sub = yaml.safe_load(f)
            writer = (sub.get("connections") or {}).get("writer")
            if writer:
                return dict(writer)
        except Exception:
            pass
    return {
        "crm": "postgresql://app:app@localhost:5000/crm_service_db",
        "catalog": "postgresql://app:app@localhost:5000/catalog_service_db",
        "pos": "postgresql://app:app@localhost:5000/pos_service_db",
        "wms": "postgresql://app:app@localhost:5000/wms_service_db",
    }

DB_CONFIG = _load_db_config()

REGIONS = [
    ("RU-MOW", "Москва"),
    ("RU-SPE", "Санкт-Петербург"),
    ("RU-NIZ", "Нижний Новгород"),
    ("RU-KDA", "Краснодар"),
    ("RU-SVE", "Екатеринбург"),
    ("RU-NOV", "Новосибирск"),
    ("RU-TAT", "Казань"),
]

FIRST_NAMES_M = ["Александр", "Дмитрий", "Максим", "Сергей", "Андрей", "Алексей", "Артем", "Иван", "Михаил", "Никита"]
FIRST_NAMES_F = ["Анна", "Елена", "Мария", "Ольга", "Татьяна", "Наталья", "Ирина", "Екатерина", "Светлана", "Юлия"]
LAST_NAMES = ["Иванов", "Смирнов", "Кузнецов", "Попов", "Васильев", "Петров", "Соколов", "Михайлов", "Новиков", "Федоров"]

DRUG_NAMES = [
    ("Парацетамол", "Парацетамол", "Таблетки", "otc", False),
    ("Ибупрофен", "Ибупрофен", "Капсулы", "otc", False),
    ("Амоксициллин", "Амоксициллин", "Таблетки", "rx", True),
    ("Азитромицин", "Азитромицин", "Капсулы", "rx", True),
    ("Омепразол", "Омепразол", "Капсулы", "otc", False),
    ("Ксилометазолин", "Ксилометазолин", "Спрей", "otc", False),
    ("Лоратадин", "Лоратадин", "Таблетки", "otc", False),
    ("Цефтриаксон", "Цефтриаксон", "Порошок для инъекций", "rx", True),
    ("Метформин", "Метформин", "Таблетки", "rx", True),
    ("Аторвастатин", "Аторвастатин", "Таблетки", "rx", True),
    ("Бисопролол", "Бисопролол", "Таблетки", "rx", True),
    ("Амброксол", "Амброксол", "Сироп", "otc", False),
    ("Панкреатин", "Панкреатин", "Таблетки", "otc", False),
    ("Дротаверин", "Дротаверин", "Таблетки", "otc", False),
    ("Аскорбиновая кислота", "Аскорбиновая кислота", "Драже", "supplement", False),
    ("Витамин D3", "Колекальциферол", "Капли", "supplement", False),
    ("Тонометр автоматический", "Медицинское изделие", "Прибор", "device", False),
    ("Термометр цифровой", "Медицинское изделие", "Прибор", "device", False),
    ("Крем пантенол", "Декспантенол", "Крем", "cosmetics", False),
    ("Шампунь лечебный", "Кетоконазол", "Шампунь", "cosmetics", False),
]

MANUFACTURERS = ["Фармстандарт", "Озон Фарма", "Нижфарм", "Вертекс", "Акрихин", "Биннофарм", "Гедеон Рихтер", "КРКА", "Тева", "Новартис"]
SUPPLIERS = ["Протек", "Катрен", "Пульс", "Фармкомплект", "БСС", "Гранд Капитал", "Р-Фарм", "Фармасинтез", "СИА Интернейшнл", "Медэкспорт", "Фармстандарт-Трейд", "Здравсервис", "Аптека-Холдинг", "Фармлэнд", "Еврофарм"]


def seed_crm(conn, rng, n_customers=2500):
    print(f"Seeding CRM ({n_customers} customers)...")
    cur = conn.cursor()
    cur.execute("SELECT count(*) FROM customer WHERE customer_bk LIKE 'CUST-%'")
    if cur.fetchone()[0] >= n_customers:
        print("  CRM already seeded.")
        cur.close()
        return
    
    customers = []
    base_date = datetime(2024, 1, 1, tzinfo=timezone.utc)
    for i in range(1, n_customers + 1):
        cust_bk = f"CUST-{i:06d}"
        is_m = rng.random() < 0.5
        fname = rng.choice(FIRST_NAMES_M if is_m else FIRST_NAMES_F)
        lname = rng.choice(LAST_NAMES) + ("" if is_m else "а")
        fullname = f"{lname} {fname}"
        phone = f"+79{rng.randint(100000000, 999999999)}"
        email = f"user_{i}@pharmamail.ru"
        birth_year = rng.randint(1940, 2005)
        sex = "M" if is_m else "F"
        reg, city = rng.choice(REGIONS)
        loyalty_lvl = rng.choice(["bronze", "silver", "gold", "platinum"])
        reg_dt = base_date + timedelta(days=rng.randint(0, 700), seconds=rng.randint(0, 86400))
        marketing_opt_in = rng.random() < 0.7
        
        customers.append((
            cust_bk, fullname, phone, email, birth_year, sex, city, reg,
            loyalty_lvl, False, reg_dt, reg_dt
        ))
        
    execute_values(cur, """
        INSERT INTO customer (customer_bk, full_name, phone, email, birth_year, sex, city, region,
                              loyalty_level, is_deleted, registered_at, updated_at)
        VALUES %s
        ON CONFLICT (customer_bk) DO NOTHING
    """, customers)
    conn.commit()

    # Read back customer IDs
    cur.execute("SELECT id, customer_bk, registered_at FROM customer WHERE customer_bk LIKE 'CUST-%'")
    cust_rows = cur.fetchall()
    cust_map = {r[1]: (r[0], r[2]) for r in cust_rows}

    # 1800 loyalty cards (>= 1500 required)
    cards = []
    for i in range(1, int(n_customers * 0.75) + 1):
        cust_bk = f"CUST-{i:06d}"
        if cust_bk not in cust_map:
            continue
        c_id, reg_dt = cust_map[cust_bk]
        card_bk = f"CARD-{i:06d}"
        r_status = rng.random()
        if r_status < 0.90:
            status = "active"
            closed_at = None
        elif r_status < 0.95:
            status = "blocked"
            closed_at = None
        else:
            status = "closed"
            closed_at = reg_dt + timedelta(days=rng.randint(10, 100))
        
        bonus_bal = round(rng.uniform(0, 1500), 2)
        cards.append((
            c_id, card_bk, cust_bk, status, bonus_bal, reg_dt, closed_at, reg_dt
        ))
        
    execute_values(cur, """
        INSERT INTO loyalty_card (customer_id, card_bk, customer_bk, status, bonus_balance,
                                  issued_at, closed_at, updated_at)
        VALUES %s
        ON CONFLICT (card_bk) DO NOTHING
    """, cards)
    conn.commit()
    cur.close()
    print("  CRM seeding finished.")


def seed_catalog(conn, rng, n_sku=600):
    print(f"Seeding Catalog ({n_sku} SKUs)...")
    cur = conn.cursor()
    cur.execute("SELECT count(*) FROM sku WHERE sku LIKE 'SKU-%'")
    if cur.fetchone()[0] >= n_sku:
        print("  Catalog already seeded.")
        cur.close()
        return

    # INNs
    inns = []
    inn_names = list({d[1] for d in DRUG_NAMES})
    while len(inn_names) < 200:
        inn_names.append(f"Вещество-{len(inn_names)+1}")
    for i, iname in enumerate(inn_names, 1):
        inns.append((f"INN-{i:04d}", iname))
    execute_values(cur, "INSERT INTO inn (inn_bk, inn_name) VALUES %s ON CONFLICT (inn_bk) DO NOTHING", inns)
    conn.commit()
    
    # SKUs
    skus = []
    for i in range(1, n_sku + 1):
        sku_bk = f"SKU-{i:05d}"
        template = DRUG_NAMES[(i - 1) % len(DRUG_NAMES)]
        sku_name = f"{template[0]} {rng.choice([100, 200, 500])}мг №{rng.choice([10, 20, 30, 50])} (Форма {i})"
        mfg = rng.choice(MANUFACTURERS)
        form = template[2]
        cat = template[3]
        is_rx = template[4]
        is_vital = (i % 3 == 0)
        pack_qty = rng.choice([1.0, 10.0, 20.0, 30.0])
        skus.append((sku_bk, sku_name, mfg, form, cat, is_rx, is_vital, pack_qty, True, False))

    execute_values(cur, """
        INSERT INTO sku (sku, sku_name, manufacturer_name, drug_form, category,
                         is_rx, is_vital, pack_qty, is_active, is_deleted)
        VALUES %s
        ON CONFLICT (sku) DO NOTHING
    """, skus)
    conn.commit()

    # Read back SKU IDs
    cur.execute("SELECT id, sku FROM sku WHERE sku LIKE 'SKU-%'")
    sku_map = {r[1]: r[0] for r in cur.fetchall()}

    # Prices (3 intervals per SKU: 2 past, 1 current open)
    prices = []
    for i in range(1, n_sku + 1):
        sku_bk = f"SKU-{i:05d}"
        sku_id = sku_map[sku_bk]
        if i <= int(n_sku * 0.10):
            base_price = round(rng.uniform(1500.0, 5000.0), 2)
        else:
            base_price = round(rng.uniform(50.0, 600.0), 2)
            
        old_price = round(base_price * rng.uniform(0.85, 0.95), 2)
        prices.append((sku_id, sku_bk, "chain", "ALL", old_price, "RUB",
                       datetime(2024, 1, 1, tzinfo=timezone.utc),
                       datetime(2025, 6, 1, tzinfo=timezone.utc),
                       False))
        mid_price = round(base_price * rng.uniform(0.95, 1.05), 2)
        prices.append((sku_id, sku_bk, "chain", "ALL", mid_price, "RUB",
                       datetime(2025, 6, 1, tzinfo=timezone.utc),
                       datetime(2026, 1, 1, tzinfo=timezone.utc),
                       False))
        prices.append((sku_id, sku_bk, "chain", "ALL", base_price, "RUB",
                       datetime(2026, 1, 1, tzinfo=timezone.utc),
                       None,
                       True))

    execute_values(cur, """
        INSERT INTO price (sku_id, sku, price_scope, scope_bk, price, currency,
                           valid_from, valid_to, is_current)
        VALUES %s
        ON CONFLICT DO NOTHING
    """, prices)
    conn.commit()
    cur.close()
    print("  Catalog seeding finished.")


def seed_wms(conn, rng, n_batches=3500, n_purchases=6000, n_movements=22000, n_stock=6000, n_sku=600, n_pharmacies=35):
    print(f"Seeding WMS ({n_batches} batches, {n_purchases} purchases, {n_movements} movements)...")
    cur = conn.cursor()
    cur.execute("SELECT count(*) FROM stock_balance")
    if cur.fetchone()[0] >= n_stock:
        print("  WMS already seeded.")
        cur.close()
        return

    # Suppliers
    suppliers = []
    for i, sname in enumerate(SUPPLIERS, 1):
        suppliers.append((f"SUP-{i:03d}", sname, "RUS", True))
    execute_values(cur, "INSERT INTO supplier (supplier_bk, supplier_name, country, is_active) VALUES %s ON CONFLICT (supplier_bk) DO NOTHING", suppliers)

    # DCs
    dcs = []
    for i in range(1, 6):
        reg, city = REGIONS[(i - 1) % len(REGIONS)]
        dcs.append((f"DC-{i:03d}", f"РЦ {city} №{i}", reg, city, True))
    execute_values(cur, "INSERT INTO distribution_center (dc_bk, dc_name, region, city, is_active) VALUES %s ON CONFLICT (dc_bk) DO NOTHING", dcs)
    conn.commit()

    cur.execute("SELECT id, supplier_bk FROM supplier")
    sup_map = {r[1]: r[0] for r in cur.fetchall()}
    cur.execute("SELECT id, dc_bk FROM distribution_center")
    dc_map = {r[1]: r[0] for r in cur.fetchall()}

    # Batches
    cur.execute("SELECT count(*) FROM batch WHERE batch_bk LIKE 'BATCH-%'")
    if cur.fetchone()[0] < n_batches:
        batches = []
        for i in range(1, n_batches + 1):
            batch_bk = f"BATCH-{i:06d}"
            sku_idx = ((i - 1) % n_sku) + 1
            sku_bk = f"SKU-{sku_idx:05d}"
            series = f"S{20250000 + i}"
            mfg_date = date(2025, 1, 1) + timedelta(days=rng.randint(0, 300))
            exp_date = mfg_date + timedelta(days=rng.randint(750, 1500))
            rcv_dt = datetime(2025, 6, 1, tzinfo=timezone.utc) + timedelta(days=rng.randint(0, 200))
            batches.append((batch_bk, sku_bk, series, mfg_date, exp_date, rcv_dt))
            
        execute_values(cur, """
            INSERT INTO batch (batch_bk, sku, series_no, manufactured_date, expiry_date, received_at)
            VALUES %s
            ON CONFLICT (batch_bk) DO NOTHING
        """, batches)
        conn.commit()

    cur.execute("SELECT id, batch_bk, sku FROM batch WHERE batch_bk LIKE 'BATCH-%'")
    batch_rows = cur.fetchall()
    batch_map = {r[1]: (r[0], r[2]) for r in batch_rows}

    # Purchases (6000 lines)
    purchases = []
    for i in range(1, n_purchases + 1):
        po_no = (i - 1) // 5 + 1
        po_bk = f"PO-{po_no:05d}"
        line_no = ((i - 1) % 5) + 1
        sup_bk = f"SUP-{((i - 1) % len(SUPPLIERS)) + 1:03d}"
        sup_id = sup_map[sup_bk]
        dc_bk = f"DC-{((i - 1) % 5) + 1:03d}"
        dc_id = dc_map[dc_bk]
        
        batch_bk = f"BATCH-{((i - 1) % n_batches) + 1:06d}"
        b_id, sku_bk = batch_map[batch_bk]
        
        ord_dt = datetime(2025, 6, 1, tzinfo=timezone.utc) + timedelta(days=rng.randint(0, 150))
        rcv_dt = ord_dt + timedelta(days=rng.randint(2, 10))
        qty = round(rng.uniform(50.0, 500.0), 3)
        unit_cost = round(rng.uniform(30.0, 800.0), 2)
        line_cost = float((Decimal(str(qty)) * Decimal(str(unit_cost))).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))
        
        purchases.append((
            po_bk, line_no, sup_id, sup_bk, dc_id, dc_bk, sku_bk, b_id, batch_bk,
            ord_dt, rcv_dt, qty, unit_cost, line_cost, "RUB"
        ))
        
    execute_values(cur, """
        INSERT INTO purchase_line (purchase_bk, line_no, supplier_id, supplier_bk, dc_id, dc_bk,
                                  sku, batch_id, batch_bk, ordered_at, received_at, quantity,
                                  unit_cost, line_cost, currency)
        VALUES %s
        ON CONFLICT DO NOTHING
    """, purchases)
    conn.commit()

    # Movements (22000 rows)
    movements = []
    for i in range(1, n_movements + 1):
        mov_bk = f"MOV-{i:07d}"
        batch_bk = f"BATCH-{((i - 1) % n_batches) + 1:06d}"
        b_id, sku_bk = batch_map[batch_bk]
        dc_bk = f"DC-{((i - 1) % 5) + 1:03d}"
        ph_bk = f"PH-{((i - 1) % n_pharmacies) + 1:03d}"
        
        disp_dt = datetime(2025, 8, 1, tzinfo=timezone.utc) + timedelta(days=rng.randint(0, 480))
        moved_dt = disp_dt + timedelta(hours=rng.randint(2, 24))
        qty = round(rng.uniform(10.0, 100.0), 3)
        
        movements.append((
            mov_bk, b_id, batch_bk, sku_bk, "transfer", "dc", dc_bk, "pharmacy", ph_bk,
            qty, disp_dt, moved_dt
        ))
        
    execute_values(cur, """
        INSERT INTO movement (movement_bk, batch_id, batch_bk, sku, movement_type,
                              src_type, src_bk, dst_type, dst_bk, qty, dispatched_at, moved_at)
        VALUES %s
        ON CONFLICT (movement_bk) DO NOTHING
    """, movements)
    conn.commit()

    # Stocks (6000 rows)
    stocks = []
    stock_keys = set()
    for i in range(1, n_stock + 1):
        batch_bk = f"BATCH-{((i - 1) % n_batches) + 1:06d}"
        b_id, sku_bk = batch_map[batch_bk]
        if i % 3 == 0:
            loc_type = "dc"
            loc_bk = f"DC-{(i % 5) + 1:03d}"
        else:
            loc_type = "pharmacy"
            loc_bk = f"PH-{(i % n_pharmacies) + 1:03d}"
            
        key = (loc_type, loc_bk, batch_bk)
        if key in stock_keys:
            continue
        stock_keys.add(key)
        
        qty_on_hand = round(rng.uniform(10.0, 500.0), 3)
        stocks.append((loc_type, loc_bk, sku_bk, b_id, batch_bk, qty_on_hand))
        
    execute_values(cur, """
        INSERT INTO stock_balance (location_type, location_bk, sku, batch_id, batch_bk, qty_on_hand)
        VALUES %s
        ON CONFLICT (location_type, location_bk, batch_bk) DO NOTHING
    """, stocks)
    conn.commit()
    cur.close()
    print("  WMS seeding finished.")


def seed_pos(conn, rng, n_receipts=22000, n_pharmacies=35, n_sku=600, n_batches=3500, n_customers=2500, is_delta=False):
    print(f"Seeding POS ({n_receipts} receipts, delta={is_delta})...")
    cur = conn.cursor()
    
    # 1. Pharmacies & cash registers & shifts
    cur.execute("SELECT count(*) FROM pharmacy WHERE pharmacy_bk LIKE 'PH-%'")
    if cur.fetchone()[0] == 0:
        pharmacies = []
        for i in range(1, n_pharmacies + 1):
            ph_bk = f"PH-{i:03d}"
            reg, city = REGIONS[(i - 1) % len(REGIONS)]
            pharmacies.append((ph_bk, f"Аптека №{i}", reg, city, f"ул. Ленина, д. {i}", date(2023, 1, 1), None, True))
        
        execute_values(cur, """
            INSERT INTO pharmacy (pharmacy_bk, pharmacy_name, region, city, address, opened_at, closed_at, is_active)
            VALUES %s ON CONFLICT (pharmacy_bk) DO NOTHING
        """, pharmacies)
        conn.commit()

    cur.execute("SELECT id, pharmacy_bk FROM pharmacy WHERE pharmacy_bk LIKE 'PH-%'")
    ph_map = {r[1]: r[0] for r in cur.fetchall()}

    cur.execute("SELECT count(*) FROM cash_register WHERE register_bk LIKE 'CR-%'")
    if cur.fetchone()[0] == 0:
        cash_regs = []
        for i in range(1, n_pharmacies + 1):
            ph_bk = f"PH-{i:03d}"
            ph_id = ph_map[ph_bk]
            for r in range(1, 3):
                reg_bk = f"CR-{i:03d}-{r}"
                cash_regs.append((ph_id, ph_bk, reg_bk, True))
        execute_values(cur, """
            INSERT INTO cash_register (pharmacy_id, pharmacy_bk, register_bk, is_active)
            VALUES %s ON CONFLICT (register_bk) DO NOTHING
        """, cash_regs)
        conn.commit()

    cur.execute("SELECT id, register_bk FROM cash_register WHERE register_bk LIKE 'CR-%'")
    cr_map = {r[1]: r[0] for r in cur.fetchall()}

    cur.execute("SELECT count(*) FROM shift WHERE shift_bk LIKE 'SHIFT-%'")
    if cur.fetchone()[0] == 0:
        shifts = []
        for i in range(1, n_pharmacies + 1):
            for r in range(1, 3):
                reg_bk = f"CR-{i:03d}-{r}"
                cr_id = cr_map[reg_bk]
                for s in range(1, 11):
                    shift_bk = f"SHIFT-{i:03d}-{r}-{s}"
                    shifts.append((cr_id, shift_bk, f"CASHIER-{rng.randint(1, 50):03d}",
                                   datetime(2025, 12, 1, tzinfo=timezone.utc), None, "closed"))
        execute_values(cur, """
            INSERT INTO shift (cash_register_id, shift_bk, cashier_bk, opened_at, closed_at, status)
            VALUES %s ON CONFLICT (shift_bk) DO NOTHING
        """, shifts)
        conn.commit()

    cur.execute("SELECT id, shift_bk, cashier_bk FROM shift WHERE shift_bk LIKE 'SHIFT-%'")
    shift_map = {r[1]: (r[0], r[2]) for r in cur.fetchall()}

    # Check existing receipts
    cur.execute("SELECT count(*) FROM receipt WHERE receipt_bk LIKE 'RCPT-%'")
    existing_receipts = cur.fetchone()[0]
    if existing_receipts >= n_receipts and not is_delta:
        print(f"  POS already has {existing_receipts} receipts. Skipping initial seed.")
        cur.close()
        return

    # Read SKU info from Catalog
    cat_conn = psycopg2.connect(DB_CONFIG["catalog"])
    cat_cur = cat_conn.cursor()
    cat_cur.execute("SELECT s.sku, p.price, s.is_rx, s.sku_name FROM contract.v_price p JOIN contract.v_sku s USING (sku) WHERE p.is_current = true")
    sku_catalog = {r[0]: (float(r[1]), r[2], r[3]) for r in cat_cur.fetchall()}
    cat_conn.close()

    # Read Batches from WMS
    wms_conn = psycopg2.connect(DB_CONFIG["wms"])
    wms_cur = wms_conn.cursor()
    wms_cur.execute("SELECT batch_bk, sku, expiry_date FROM contract.v_batch")
    batch_info = {}
    batches_by_sku = {}
    for b, s, exp in wms_cur.fetchall():
        batch_info[b] = (s, exp)
        batches_by_sku.setdefault(s, []).append(b)
    wms_conn.close()

    # Read customers from CRM
    crm_conn = psycopg2.connect(DB_CONFIG["crm"])
    crm_cur = crm_conn.cursor()
    crm_cur.execute("SELECT customer_bk FROM contract.v_customer")
    all_customers = [r[0] for r in crm_cur.fetchall()]
    crm_conn.close()

    # Pharmacy weights (for pharmacy_cv >= 0.15)
    ph_weights = [1.0 + (i % 7) * 0.4 for i in range(1, n_pharmacies + 1)]
    pharmacies_list = [f"PH-{i:03d}" for i in range(1, n_pharmacies + 1)]

    # SKU distribution for Pareto longtail
    all_skus = list(sku_catalog.keys())
    top_10_count = max(1, int(len(all_skus) * 0.10))
    top_skus = all_skus[:top_10_count]
    rest_skus = all_skus[top_10_count:]
    
    # Seasonality weights by ISO day of week (max/min = 1.45 >= 1.25)
    dow_weights = {1: 1.0, 2: 1.05, 3: 1.10, 4: 1.15, 5: 1.35, 6: 1.45, 7: 1.30}

    start_receipt_idx = existing_receipts + 1
    total_to_generate = (n_receipts - existing_receipts) if not is_delta else n_receipts

    print(f"  Generating {total_to_generate} receipts starting from index {start_receipt_idx}...")

    chunk_size = 1000
    generated = 0
    recent_sales = []

    while generated < total_to_generate:
        current_chunk = min(chunk_size, total_to_generate - generated)
        receipt_rows = []
        line_rows = []
        payment_rows = []
        
        for k in range(current_chunk):
            rec_num = start_receipt_idx + generated + k
            rec_bk = f"RCPT-{rec_num:08d}"
            
            ph_bk = rng.choices(pharmacies_list, weights=ph_weights)[0]
            ph_id = ph_map[ph_bk]
            i_ph = int(ph_bk.split("-")[1])
            cr_idx = rng.choice([1, 2])
            shift_idx = rng.randint(1, 10)
            shift_bk = f"SHIFT-{i_ph:03d}-{cr_idx}-{shift_idx}"
            shift_id, cashier_bk = shift_map[shift_bk]
            
            # Timestamp with weekly seasonality (12 months: Dec 2025 - Dec 2026)
            while True:
                candidate_dt = datetime(2025, 12, 1, tzinfo=timezone.utc) + timedelta(
                    days=rng.randint(0, 365),
                    hours=rng.randint(8, 21),
                    minutes=rng.randint(0, 59),
                    seconds=rng.randint(0, 59)
                )
                dow = candidate_dt.isoweekday()
                if rng.random() <= (dow_weights[dow] / 1.5):
                    receipt_dt = candidate_dt
                    break

            # 45% anonymous (no_card bonus: 30% - 60%)
            if rng.random() < 0.45 or not all_customers:
                cust_bk = None
            else:
                cust_bk = rng.choice(all_customers)
                
            # 2.5% refunds (refunds bonus: 1% - 5%)
            is_refund = (rng.random() < 0.025 and len(recent_sales) > 50)
            
            if is_refund:
                doc_type = "refund"
                parent_idx = rng.randrange(len(recent_sales))
                parent_sale = recent_sales.pop(parent_idx)
                parent_rcpt_bk = parent_sale["bk"]
                p_item = rng.choice(parent_sale["lines"])
                sku = p_item["sku"]
                batch_bk = p_item["batch_bk"]
                unit_price = p_item["unit_price"]
                qty = p_item["qty"]
                disc = p_item["disc"]
                line_amt = p_item["line_amt"]
                is_rx = p_item["is_rx"]
                sku_name = p_item["name"]
                presc_bk = f"RX-{rec_bk}" if is_rx else None
                
                total_amt = line_amt
                disc_amt = disc
                
                b_info = batch_info.get(batch_bk)
                b_expiry = b_info[1] if b_info else date(2028, 1, 1)
                line_presc = presc_bk if is_rx else None
                
                receipt_rows.append((
                    rec_bk, ph_id, ph_bk, shift_id, shift_bk, cashier_bk, cust_bk,
                    receipt_dt, doc_type, parent_rcpt_bk, total_amt, disc_amt, "RUB", presc_bk
                ))
                line_rows.append((
                    rec_bk, 1, sku, batch_bk, qty, unit_price, disc, line_amt, is_rx, sku_name, b_expiry, line_presc
                ))
                payment_rows.append((
                    rec_bk, 1, "card", total_amt, "RUB"
                ))
            else:
                doc_type = "sale"
                parent_rcpt_bk = None
                
                n_lines = rng.randint(2, 5)
                has_rx = False
                lines_data = []
                calc_total = 0.0
                calc_disc = 0.0
                
                for line_idx in range(1, n_lines + 1):
                    # 55% from top 10% SKUs
                    if rng.random() < 0.55:
                        sku = rng.choice(top_skus)
                    else:
                        sku = rng.choice(rest_skus)
                        
                    unit_price, is_rx, sku_name = sku_catalog[sku]
                    if is_rx:
                        has_rx = True
                        
                    avail_batches = batches_by_sku.get(sku)
                    batch_bk = rng.choice(avail_batches) if avail_batches else f"BATCH-{(rec_num % n_batches) + 1:06d}"
                    b_info = batch_info.get(batch_bk)
                    b_expiry = b_info[1] if b_info else date(2028, 1, 1)
                    line_presc = f"RX-{rec_bk}" if is_rx else None
                        
                    qty = float(rng.choice([1.0, 2.0, 3.0]))
                    if rng.random() < 0.10:
                        disc = float((Decimal(str(unit_price)) * Decimal(str(qty)) * Decimal("0.10")).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))
                    else:
                        disc = 0.00
                        
                    line_amt = float((Decimal(str(qty)) * Decimal(str(unit_price)) - Decimal(str(disc))).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))
                    calc_total += line_amt
                    calc_disc += disc
                    
                    lines_data.append({
                        "line_no": line_idx, "sku": sku, "batch_bk": batch_bk,
                        "qty": qty, "unit_price": unit_price, "disc": disc,
                        "line_amt": line_amt, "is_rx": is_rx, "name": sku_name,
                        "expiry": b_expiry, "presc": line_presc
                    })
                    
                calc_total = round(calc_total, 2)
                calc_disc = round(calc_disc, 2)
                presc_bk = f"RX-{rec_bk}" if has_rx else None
                
                receipt_rows.append((
                    rec_bk, ph_id, ph_bk, shift_id, shift_bk, cashier_bk, cust_bk,
                    receipt_dt, doc_type, parent_rcpt_bk, calc_total, calc_disc, "RUB", presc_bk
                ))
                
                for ld in lines_data:
                    line_rows.append((
                        rec_bk, ld["line_no"], ld["sku"], ld["batch_bk"],
                        ld["qty"], ld["unit_price"], ld["disc"], ld["line_amt"],
                        ld["is_rx"], ld["name"], ld["expiry"], ld["presc"]
                    ))
                    
                pay_r = rng.random()
                if pay_r < 0.80 or calc_total <= 50.0:
                    payment_rows.append((rec_bk, 1, "card", calc_total, "RUB"))
                elif pay_r < 0.95:
                    payment_rows.append((rec_bk, 1, "cash", calc_total, "RUB"))
                else:
                    part1 = round(calc_total * 0.70, 2)
                    part2 = round(calc_total - part1, 2)
                    payment_rows.append((rec_bk, 1, "card", part1, "RUB"))
                    payment_rows.append((rec_bk, 2, "bonus", part2, "RUB"))
                    
                recent_sales.append({
                    "bk": rec_bk, "total": calc_total, "lines": lines_data
                })
                if len(recent_sales) > 500:
                    recent_sales.pop(0)

        # Batch insert receipts and retrieve IDs
        ret = execute_values(cur, """
            INSERT INTO receipt (receipt_bk, pharmacy_id, pharmacy_bk, shift_id, shift_bk,
                                cashier_bk, customer_bk, receipt_dt, doc_type, parent_receipt_bk,
                                total_amount, discount_amount, currency, prescription_bk)
            VALUES %s
            RETURNING id, receipt_bk
        """, receipt_rows, fetch=True)
        rcpt_id_map = {r[1]: r[0] for r in ret}
        
        line_tuples = [
            (rcpt_id_map[rec_bk], rec_bk, line_no, sku, batch_bk, qty, unit_price, disc, line_amt, is_rx, name, b_expiry, presc)
            for (rec_bk, line_no, sku, batch_bk, qty, unit_price, disc, line_amt, is_rx, name, b_expiry, presc) in line_rows
        ]
        execute_values(cur, """
            INSERT INTO receipt_line (receipt_id, receipt_bk, line_no, sku, batch_bk, quantity,
                                     unit_price, line_discount, line_amount, is_rx_snapshot, sku_name_snapshot,
                                     batch_expiry_date, prescription_bk)
            VALUES %s
        """, line_tuples)
        
        payment_tuples = [
            (rcpt_id_map[rec_bk], rec_bk, p_no, method, amt, curr)
            for (rec_bk, p_no, method, amt, curr) in payment_rows
        ]
        execute_values(cur, """
            INSERT INTO payment (receipt_id, receipt_bk, payment_no, payment_method, amount, currency)
            VALUES %s
        """, payment_tuples)
        
        conn.commit()
        generated += current_chunk
        print(f"    Progress: {generated} / {total_to_generate} receipts committed...")

    cur.close()
    print("  POS seeding finished.")


def main():
    parser = argparse.ArgumentParser(description="Deterministic HW01 Data Generator")
    parser.add_argument("--seed", type=int, default=42, help="RNG seed for determinism")
    parser.add_argument("--receipts", type=int, default=None, help="Receipts count to generate (delta mode if provided)")
    args = parser.parse_args()

    rng = random.Random(args.seed)

    print(f"Starting seed process with seed={args.seed}...")
    
    # CRM
    crm_conn = psycopg2.connect(DB_CONFIG["crm"])
    seed_crm(crm_conn, rng, n_customers=2500)
    crm_conn.close()

    # Catalog
    cat_conn = psycopg2.connect(DB_CONFIG["catalog"])
    seed_catalog(cat_conn, rng, n_sku=600)
    cat_conn.close()

    # WMS
    wms_conn = psycopg2.connect(DB_CONFIG["wms"])
    seed_wms(wms_conn, rng, n_batches=3500, n_purchases=6000, n_movements=22000, n_stock=6000, n_sku=600, n_pharmacies=35)
    wms_conn.close()

    # POS
    pos_conn = psycopg2.connect(DB_CONFIG["pos"])
    if args.receipts is not None:
        seed_pos(pos_conn, rng, n_receipts=args.receipts, is_delta=True)
    else:
        seed_pos(pos_conn, rng, n_receipts=22000, is_delta=False)
    pos_conn.close()

    print("=== SEEDING COMPLETED SUCCESSFULLY! ===")


if __name__ == "__main__":
    main()
