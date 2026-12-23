#!/usr/bin/env python3
"""
Инкрементальный загрузчик DDS (scripts/load_dds.py) для стека MinIO/S3 + Trino + Iceberg.

Поддерживает 3 режима вызова (по протоколу ДЗ №2):
  1. python scripts/load_dds.py                        -> создаёт новый batch_id, грузит всё новое от meta_watermarks
  2. python scripts/load_dds.py --batch-id ID          -> грузит всё новое и сохраняет переданный batch_id
  3. python scripts/load_dds.py --batch-id ID --replay -> заново читает сохранённый offsets_json для ID без дублей

Принципы:
  - Читает ТОЛЬКО iceberg.raw.cdc_events в полуоткрытых диапазонах [start_offset, end_offset).
  - Вся тяжёлая обработка (JSON -> типы -> MERGE INTO) выполняется в Trino.
  - После каждого DML/DDL обязательно вызывается cur.fetchall(), чтобы дождаться коммита Iceberg snapshot.
  - Идемпотентность для SCD1 и фактов: MERGE INTO по бизнес-ключу.
  - Идемпотентность для SCD2:
      * dim_price_history — MERGE по (sku, price_scope, scope_bk, valid_from)
      * dim_sku_history   — детерминированный valid_from из события (after.updated_at), пропуск при совпадении
"""

import argparse
import json
import os
import sys
import time
import uuid
from datetime import datetime, timezone
import trino


def sql_str(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def sql_ts_utc(dt: datetime) -> str:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return f"TIMESTAMP '{dt.strftime('%Y-%m-%d %H:%M:%S.%f')} UTC'"


def parse_iso_ts(text: str) -> datetime:
    s = text.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def exec_sql(cur, sql: str) -> list:
    cur.execute(sql)
    return cur.fetchall()


def build_range_where(ranges: list[dict], topics: set[str] | None = None) -> str:
    clauses = []
    for r in ranges:
        if topics is not None and r["topic"] not in topics:
            continue
        clauses.append(
            f"(topic = {sql_str(r['topic'])} AND partition_id = {int(r['partition'])} "
            f"AND kafka_offset >= {int(r['start_offset'])} AND kafka_offset < {int(r['end_offset'])})"
        )
    if not clauses:
        return "1 = 0"
    return "(" + " OR ".join(clauses) + ")"


def batch_cte(catalog: str, ranges: list[dict], topics: set[str]) -> str:
    where = build_range_where(ranges, topics)
    return f"""
    WITH raw_slice AS (
        SELECT
            topic,
            partition_id,
            kafka_offset,
            source_system,
            source_table,
            event_key,
            op,
            payload,
            ingested_at,
            ROW_NUMBER() OVER (
                PARTITION BY topic, partition_id, kafka_offset
                ORDER BY ingested_at DESC
            ) AS rn
        FROM {catalog}.raw.cdc_events
        WHERE {where}
    ),
    batch_events AS (
        SELECT * FROM raw_slice WHERE rn = 1
    )
    """


def get_watermarks(cur, catalog: str) -> dict[tuple[str, int], int]:
    rows = exec_sql(cur, f"SELECT topic, partition_id, next_offset FROM {catalog}.dwh_detailed.meta_watermarks")
    return {(r[0], int(r[1])): int(r[2]) for r in rows}


def get_raw_max_offsets(cur, catalog: str) -> dict[tuple[str, int], int]:
    rows = exec_sql(
        cur,
        f"SELECT topic, partition_id, MAX(kafka_offset) FROM {catalog}.raw.cdc_events GROUP BY topic, partition_id",
    )
    return {(r[0], int(r[1])): int(r[2]) for r in rows}


def compute_new_ranges(watermarks: dict[tuple[str, int], int], max_offsets: dict[tuple[str, int], int]) -> list[dict]:
    ranges = []
    for (topic, part), max_off in sorted(max_offsets.items()):
        start_off = watermarks.get((topic, part), 0)
        end_off = max_off + 1
        if end_off > start_off:
            ranges.append(
                {
                    "topic": topic,
                    "partition": int(part),
                    "start_offset": int(start_off),
                    "end_offset": int(end_off),
                }
            )
    return ranges


def count_events_in_ranges(cur, catalog: str, ranges: list[dict]) -> int:
    if not ranges:
        return 0
    where = build_range_where(ranges)
    sql = f"""
    WITH dedup AS (
        SELECT topic, partition_id, kafka_offset,
               ROW_NUMBER() OVER (PARTITION BY topic, partition_id, kafka_offset ORDER BY ingested_at DESC) AS rn
        FROM {catalog}.raw.cdc_events
        WHERE {where}
    )
    SELECT COUNT(*) FROM dedup WHERE rn = 1
    """
    return int(exec_sql(cur, sql)[0][0])


def active_topics(ranges: list[dict]) -> set[str]:
    return {r["topic"] for r in ranges}


def json_node(col_path: str) -> str:
    """Извлекает поле из $.after (или $.before при op='d')."""
    return f"CASE WHEN op = 'd' THEN json_extract_scalar(payload, '$.before.{col_path}') ELSE json_extract_scalar(payload, '$.after.{col_path}') END"


def ts_expr(col_path: str) -> str:
    """Точный парсинг ISO-8601 UTC строки Debezium с сохранением микросекунд (в отличие от from_iso8601_timestamp, который режет до мс)."""
    node = json_node(col_path)
    return (
        f"CASE WHEN ({node}) IS NULL THEN CAST(NULL AS TIMESTAMP(6) WITH TIME ZONE) "
        f"ELSE CAST(CONCAT("
        f"REPLACE(SUBSTR(({node}), 1, 19), 'T', ' '), '.', "
        f"RPAD(COALESCE(regexp_extract(({node}), '\\.(\\d+)', 1), '0'), 6, '0'), "
        f"' UTC') AS TIMESTAMP(6) WITH TIME ZONE) END"
    )


def date_expr(col_path: str) -> str:
    node = json_node(col_path)
    return f"date_add('day', CAST({node} AS BIGINT), DATE '1970-01-01')"


# =============================================================================
# Загрузка отдельных таблиц DDS (все через MERGE INTO -> идемпотентны!)
# =============================================================================

def load_dim_pharmacy(cur, catalog: str, ranges: list[dict], batch_id: str, loaded_ts: str) -> int:
    if "pos.public.pharmacy" not in active_topics(ranges):
        return 0
    cte = batch_cte(catalog, ranges, {"pos.public.pharmacy"})
    sql = f"""
    MERGE INTO {catalog}.dwh_detailed.dim_pharmacy AS t
    USING (
        {cte},
        parsed AS (
            SELECT
                {json_node('pharmacy_bk')} AS pharmacy_bk,
                {json_node('pharmacy_name')} AS pharmacy_name,
                {json_node('region')} AS region,
                {json_node('city')} AS city,
                {json_node('address')} AS address,
                {date_expr('opened_at')} AS opened_at,
                {date_expr('closed_at')} AS closed_at,
                CAST({json_node('is_active')} AS BOOLEAN) AS is_active,
                op,
                ROW_NUMBER() OVER (PARTITION BY {json_node('pharmacy_bk')} ORDER BY partition_id DESC, kafka_offset DESC) AS rn_bk
            FROM batch_events
        )
        SELECT * FROM parsed WHERE rn_bk = 1 AND pharmacy_bk IS NOT NULL
    ) AS s
    ON t.pharmacy_bk = s.pharmacy_bk
    WHEN MATCHED AND s.op = 'd' THEN DELETE
    WHEN MATCHED THEN UPDATE SET
        pharmacy_name = s.pharmacy_name,
        region = s.region,
        city = s.city,
        address = s.address,
        opened_at = s.opened_at,
        closed_at = s.closed_at,
        is_active = s.is_active,
        source_system = 'pos',
        batch_id = {sql_str(batch_id)},
        loaded_at = {loaded_ts}
    WHEN NOT MATCHED AND s.op <> 'd' THEN INSERT (
        pharmacy_bk, pharmacy_name, region, city, address, opened_at, closed_at, is_active,
        source_system, batch_id, loaded_at
    ) VALUES (
        s.pharmacy_bk, s.pharmacy_name, s.region, s.city, s.address, s.opened_at, s.closed_at, s.is_active,
        'pos', {sql_str(batch_id)}, {loaded_ts}
    )
    """
    res = exec_sql(cur, sql)
    return int(res[0][0]) if res and res[0] else 0


def load_dim_supplier(cur, catalog: str, ranges: list[dict], batch_id: str, loaded_ts: str) -> int:
    if "wms.public.supplier" not in active_topics(ranges):
        return 0
    cte = batch_cte(catalog, ranges, {"wms.public.supplier"})
    sql = f"""
    MERGE INTO {catalog}.dwh_detailed.dim_supplier AS t
    USING (
        {cte},
        parsed AS (
            SELECT
                {json_node('supplier_bk')} AS supplier_bk,
                {json_node('supplier_name')} AS supplier_name,
                {json_node('country')} AS country,
                CAST({json_node('is_active')} AS BOOLEAN) AS is_active,
                op,
                ROW_NUMBER() OVER (PARTITION BY {json_node('supplier_bk')} ORDER BY partition_id DESC, kafka_offset DESC) AS rn_bk
            FROM batch_events
        )
        SELECT * FROM parsed WHERE rn_bk = 1 AND supplier_bk IS NOT NULL
    ) AS s
    ON t.supplier_bk = s.supplier_bk
    WHEN MATCHED AND s.op = 'd' THEN DELETE
    WHEN MATCHED THEN UPDATE SET
        supplier_name = s.supplier_name,
        country = s.country,
        is_active = s.is_active,
        source_system = 'wms',
        batch_id = {sql_str(batch_id)},
        loaded_at = {loaded_ts}
    WHEN NOT MATCHED AND s.op <> 'd' THEN INSERT (
        supplier_bk, supplier_name, country, is_active, source_system, batch_id, loaded_at
    ) VALUES (
        s.supplier_bk, s.supplier_name, s.country, s.is_active, 'wms', {sql_str(batch_id)}, {loaded_ts}
    )
    """
    res = exec_sql(cur, sql)
    return int(res[0][0]) if res and res[0] else 0


def load_dim_dc(cur, catalog: str, ranges: list[dict], batch_id: str, loaded_ts: str) -> int:
    if "wms.public.distribution_center" not in active_topics(ranges):
        return 0
    cte = batch_cte(catalog, ranges, {"wms.public.distribution_center"})
    sql = f"""
    MERGE INTO {catalog}.dwh_detailed.dim_distribution_center AS t
    USING (
        {cte},
        parsed AS (
            SELECT
                {json_node('dc_bk')} AS dc_bk,
                {json_node('dc_name')} AS dc_name,
                {json_node('region')} AS region,
                {json_node('city')} AS city,
                CAST({json_node('is_active')} AS BOOLEAN) AS is_active,
                op,
                ROW_NUMBER() OVER (PARTITION BY {json_node('dc_bk')} ORDER BY partition_id DESC, kafka_offset DESC) AS rn_bk
            FROM batch_events
        )
        SELECT * FROM parsed WHERE rn_bk = 1 AND dc_bk IS NOT NULL
    ) AS s
    ON t.dc_bk = s.dc_bk
    WHEN MATCHED AND s.op = 'd' THEN DELETE
    WHEN MATCHED THEN UPDATE SET
        dc_name = s.dc_name,
        region = s.region,
        city = s.city,
        is_active = s.is_active,
        source_system = 'wms',
        batch_id = {sql_str(batch_id)},
        loaded_at = {loaded_ts}
    WHEN NOT MATCHED AND s.op <> 'd' THEN INSERT (
        dc_bk, dc_name, region, city, is_active, source_system, batch_id, loaded_at
    ) VALUES (
        s.dc_bk, s.dc_name, s.region, s.city, s.is_active, 'wms', {sql_str(batch_id)}, {loaded_ts}
    )
    """
    res = exec_sql(cur, sql)
    return int(res[0][0]) if res and res[0] else 0


def load_dim_batch(cur, catalog: str, ranges: list[dict], batch_id: str, loaded_ts: str) -> int:
    if "wms.public.batch" not in active_topics(ranges):
        return 0
    cte = batch_cte(catalog, ranges, {"wms.public.batch"})
    sql = f"""
    MERGE INTO {catalog}.dwh_detailed.dim_batch AS t
    USING (
        {cte},
        parsed AS (
            SELECT
                {json_node('batch_bk')} AS batch_bk,
                {json_node('sku')} AS sku,
                {json_node('series_no')} AS series_no,
                {date_expr('manufactured_date')} AS manufactured_date,
                {date_expr('expiry_date')} AS expiry_date,
                {ts_expr('received_at')} AS received_at,
                op,
                ROW_NUMBER() OVER (PARTITION BY {json_node('batch_bk')} ORDER BY partition_id DESC, kafka_offset DESC) AS rn_bk
            FROM batch_events
        )
        SELECT * FROM parsed WHERE rn_bk = 1 AND batch_bk IS NOT NULL
    ) AS s
    ON t.batch_bk = s.batch_bk
    WHEN MATCHED AND s.op = 'd' THEN DELETE
    WHEN MATCHED THEN UPDATE SET
        sku = s.sku,
        series_no = s.series_no,
        manufactured_date = s.manufactured_date,
        expiry_date = s.expiry_date,
        received_at = s.received_at,
        source_system = 'wms',
        batch_id = {sql_str(batch_id)},
        loaded_at = {loaded_ts}
    WHEN NOT MATCHED AND s.op <> 'd' THEN INSERT (
        batch_bk, sku, series_no, manufactured_date, expiry_date, received_at,
        source_system, batch_id, loaded_at
    ) VALUES (
        s.batch_bk, s.sku, s.series_no, s.manufactured_date, s.expiry_date, s.received_at,
        'wms', {sql_str(batch_id)}, {loaded_ts}
    )
    """
    res = exec_sql(cur, sql)
    return int(res[0][0]) if res and res[0] else 0


def load_customers(cur, catalog: str, ranges: list[dict], batch_id: str, loaded_ts: str) -> int:
    tset = active_topics(ranges)
    affected = 0
    if "crm.public.consent" in tset:
        cte = batch_cte(catalog, ranges, {"crm.public.consent"})
        sql_con = f"""
        MERGE INTO {catalog}.dwh_detailed.stg_consent AS t
        USING (
            {cte},
            parsed AS (
                SELECT
                    CAST({json_node('id')} AS BIGINT) AS id,
                    {json_node('customer_bk')} AS customer_bk,
                    {json_node('consent_type')} AS consent_type,
                    {json_node('status')} AS status,
                    (op = 'd') AS is_deleted,
                    {ts_expr('updated_at')} AS updated_at,
                    ROW_NUMBER() OVER (PARTITION BY CAST({json_node('id')} AS BIGINT) ORDER BY partition_id DESC, kafka_offset DESC) AS rn_bk
                FROM batch_events
            )
            SELECT * FROM parsed WHERE rn_bk = 1 AND id IS NOT NULL
        ) AS s
        ON t.id = s.id
        WHEN MATCHED THEN UPDATE SET
            customer_bk = s.customer_bk,
            consent_type = s.consent_type,
            status = s.status,
            is_deleted = s.is_deleted,
            batch_id = {sql_str(batch_id)},
            updated_at = COALESCE(s.updated_at, {loaded_ts})
        WHEN NOT MATCHED THEN INSERT (id, customer_bk, consent_type, status, is_deleted, batch_id, updated_at)
        VALUES (s.id, s.customer_bk, s.consent_type, s.status, s.is_deleted, {sql_str(batch_id)}, COALESCE(s.updated_at, {loaded_ts}))
        """
        res = exec_sql(cur, sql_con)
        affected += int(res[0][0]) if res and res[0] else 0

    if "crm.public.customer" in tset:
        cte = batch_cte(catalog, ranges, {"crm.public.customer"})
        sql_cust = f"""
        MERGE INTO {catalog}.dwh_detailed.dim_customer AS t
        USING (
            {cte},
            parsed AS (
                SELECT
                    {json_node('customer_bk')} AS customer_bk,
                    CAST({json_node('birth_year')} AS INTEGER) AS birth_year,
                    {json_node('sex')} AS sex,
                    {json_node('city')} AS city,
                    {json_node('region')} AS region,
                    {json_node('loyalty_level')} AS loyalty_level,
                    {ts_expr('registered_at')} AS registered_at,
                    CASE WHEN op = 'd' THEN true ELSE COALESCE(CAST({json_node('is_deleted')} AS BOOLEAN), false) END AS is_deleted,
                    {ts_expr('anonymized_at')} AS anonymized_at,
                    ROW_NUMBER() OVER (PARTITION BY {json_node('customer_bk')} ORDER BY partition_id DESC, kafka_offset DESC) AS rn_bk
                FROM batch_events
            ),
            opt_in AS (
                SELECT customer_bk, true AS marketing_opt_in
                FROM {catalog}.dwh_detailed.stg_consent
                WHERE consent_type = 'marketing' AND status = 'granted' AND is_deleted = false
                GROUP BY customer_bk
            )
            SELECT
                p.customer_bk, p.birth_year, p.sex, p.city, p.region, p.loyalty_level,
                COALESCE(o.marketing_opt_in, false) AS marketing_opt_in,
                p.registered_at, p.is_deleted, p.anonymized_at
            FROM parsed p
            LEFT JOIN opt_in o ON o.customer_bk = p.customer_bk
            WHERE p.rn_bk = 1 AND p.customer_bk IS NOT NULL
        ) AS s
        ON t.customer_bk = s.customer_bk
        WHEN MATCHED THEN UPDATE SET
            birth_year = s.birth_year,
            sex = s.sex,
            city = s.city,
            region = s.region,
            loyalty_level = s.loyalty_level,
            marketing_opt_in = s.marketing_opt_in,
            registered_at = s.registered_at,
            is_deleted = s.is_deleted,
            anonymized_at = s.anonymized_at,
            source_system = 'crm',
            batch_id = {sql_str(batch_id)},
            loaded_at = {loaded_ts}
        WHEN NOT MATCHED THEN INSERT (
            customer_bk, birth_year, sex, city, region, loyalty_level,
            marketing_opt_in, registered_at, is_deleted, anonymized_at,
            source_system, batch_id, loaded_at
        ) VALUES (
            s.customer_bk, s.birth_year, s.sex, s.city, s.region, s.loyalty_level,
            s.marketing_opt_in, s.registered_at, s.is_deleted, s.anonymized_at,
            'crm', {sql_str(batch_id)}, {loaded_ts}
        )
        """
        res = exec_sql(cur, sql_cust)
        affected += int(res[0][0]) if res and res[0] else 0

    # Если прилетело только согласие без обновления самого customer — освежаем флаг marketing_opt_in
    if "crm.public.consent" in tset:
        cte = batch_cte(catalog, ranges, {"crm.public.consent"})
        sql_refresh = f"""
        MERGE INTO {catalog}.dwh_detailed.dim_customer AS t
        USING (
            {cte},
            touched AS (
                SELECT DISTINCT {json_node('customer_bk')} AS customer_bk
                FROM batch_events
                WHERE {json_node('customer_bk')} IS NOT NULL
            ),
            opt_in AS (
                SELECT customer_bk, true AS marketing_opt_in
                FROM {catalog}.dwh_detailed.stg_consent
                WHERE consent_type = 'marketing' AND status = 'granted' AND is_deleted = false
                GROUP BY customer_bk
            )
            SELECT tc.customer_bk, COALESCE(o.marketing_opt_in, false) AS marketing_opt_in
            FROM touched tc
            LEFT JOIN opt_in o ON o.customer_bk = tc.customer_bk
        ) AS s
        ON t.customer_bk = s.customer_bk
        WHEN MATCHED THEN UPDATE SET
            marketing_opt_in = s.marketing_opt_in,
            batch_id = {sql_str(batch_id)},
            loaded_at = {loaded_ts}
        """
        exec_sql(cur, sql_refresh)

    return affected


def load_skus_and_history(cur, catalog: str, ranges: list[dict], batch_id: str, loaded_ts: str) -> int:
    tset = active_topics(ranges)
    affected = 0

    if "catalog.public.inn" in tset:
        cte = batch_cte(catalog, ranges, {"catalog.public.inn"})
        exec_sql(
            cur,
            f"""
            MERGE INTO {catalog}.dwh_detailed.stg_inn AS t
            USING (
                {cte},
                parsed AS (
                    SELECT
                        CAST({json_node('id')} AS BIGINT) AS id,
                        {json_node('inn_bk')} AS inn_bk,
                        {json_node('inn_name')} AS inn_name,
                        (op = 'd') AS is_deleted,
                        {ts_expr('updated_at')} AS updated_at,
                        ROW_NUMBER() OVER (PARTITION BY CAST({json_node('id')} AS BIGINT) ORDER BY partition_id DESC, kafka_offset DESC) AS rn_bk
                    FROM batch_events
                )
                SELECT * FROM parsed WHERE rn_bk = 1 AND id IS NOT NULL
            ) AS s
            ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET
                inn_bk = s.inn_bk, inn_name = s.inn_name, is_deleted = s.is_deleted,
                batch_id = {sql_str(batch_id)}, updated_at = COALESCE(s.updated_at, {loaded_ts})
            WHEN NOT MATCHED THEN INSERT (id, inn_bk, inn_name, is_deleted, batch_id, updated_at)
            VALUES (s.id, s.inn_bk, s.inn_name, s.is_deleted, {sql_str(batch_id)}, COALESCE(s.updated_at, {loaded_ts}))
            """,
        )

    if "catalog.public.sku_inn" in tset:
        cte = batch_cte(catalog, ranges, {"catalog.public.sku_inn"})
        exec_sql(
            cur,
            f"""
            MERGE INTO {catalog}.dwh_detailed.stg_sku_inn AS t
            USING (
                {cte},
                parsed AS (
                    SELECT
                        CAST({json_node('sku_id')} AS BIGINT) AS sku_id,
                        CAST({json_node('inn_id')} AS BIGINT) AS inn_id,
                        (op = 'd') AS is_deleted,
                        {ts_expr('updated_at')} AS updated_at,
                        ROW_NUMBER() OVER (PARTITION BY CAST({json_node('sku_id')} AS BIGINT), CAST({json_node('inn_id')} AS BIGINT) ORDER BY partition_id DESC, kafka_offset DESC) AS rn_bk
                    FROM batch_events
                )
                SELECT * FROM parsed WHERE rn_bk = 1 AND sku_id IS NOT NULL AND inn_id IS NOT NULL
            ) AS s
            ON t.sku_id = s.sku_id AND t.inn_id = s.inn_id
            WHEN MATCHED THEN UPDATE SET
                is_deleted = s.is_deleted, batch_id = {sql_str(batch_id)}, updated_at = COALESCE(s.updated_at, {loaded_ts})
            WHEN NOT MATCHED THEN INSERT (sku_id, inn_id, is_deleted, batch_id, updated_at)
            VALUES (s.sku_id, s.inn_id, s.is_deleted, {sql_str(batch_id)}, COALESCE(s.updated_at, {loaded_ts}))
            """,
        )

    if "catalog.public.sku" in tset:
        cte = batch_cte(catalog, ranges, {"catalog.public.sku"})
        exec_sql(
            cur,
            f"""
            MERGE INTO {catalog}.dwh_detailed.stg_sku_raw AS t
            USING (
                {cte},
                parsed AS (
                    SELECT
                        CAST({json_node('id')} AS BIGINT) AS id,
                        {json_node('sku')} AS sku,
                        {json_node('sku_name')} AS sku_name,
                        {json_node('manufacturer_name')} AS manufacturer_name,
                        {json_node('drug_form')} AS drug_form,
                        {json_node('category')} AS category,
                        CAST({json_node('is_rx')} AS BOOLEAN) AS is_rx,
                        CAST({json_node('is_vital')} AS BOOLEAN) AS is_vital,
                        CAST({json_node('pack_qty')} AS DECIMAL(10, 2)) AS pack_qty,
                        CAST({json_node('is_active')} AS BOOLEAN) AS is_active,
                        CASE WHEN op = 'd' THEN true ELSE COALESCE(CAST({json_node('is_deleted')} AS BOOLEAN), false) END AS is_deleted,
                        {ts_expr('updated_at')} AS updated_at,
                        ROW_NUMBER() OVER (PARTITION BY {json_node('sku')} ORDER BY partition_id DESC, kafka_offset DESC) AS rn_bk
                    FROM batch_events
                )
                SELECT * FROM parsed WHERE rn_bk = 1 AND sku IS NOT NULL
            ) AS s
            ON t.sku = s.sku
            WHEN MATCHED THEN UPDATE SET
                id = s.id, sku_name = s.sku_name, manufacturer_name = s.manufacturer_name,
                drug_form = s.drug_form, category = s.category, is_rx = s.is_rx,
                is_vital = s.is_vital, pack_qty = s.pack_qty, is_active = s.is_active,
                is_deleted = s.is_deleted, batch_id = {sql_str(batch_id)},
                updated_at = COALESCE(s.updated_at, {loaded_ts})
            WHEN NOT MATCHED THEN INSERT (
                id, sku, sku_name, manufacturer_name, drug_form, category, is_rx, is_vital,
                pack_qty, is_active, is_deleted, batch_id, updated_at
            ) VALUES (
                s.id, s.sku, s.sku_name, s.manufacturer_name, s.drug_form, s.category, s.is_rx, s.is_vital,
                s.pack_qty, s.is_active, s.is_deleted, {sql_str(batch_id)}, COALESCE(s.updated_at, {loaded_ts})
            )
            """,
        )

    # Пересобираем dim_sku только для затронутых SKU (или всех, если обновились inn/sku_inn)
    if tset & {"catalog.public.sku", "catalog.public.inn", "catalog.public.sku_inn"}:
        if tset & {"catalog.public.inn", "catalog.public.sku_inn"}:
            filter_sql = "1 = 1"
        else:
            cte = batch_cte(catalog, ranges, {"catalog.public.sku"})
            touched_rows = exec_sql(
                cur,
                f"{cte} SELECT DISTINCT {json_node('sku')} FROM batch_events WHERE {json_node('sku')} IS NOT NULL",
            )
            if touched_rows:
                in_list = ", ".join(sql_str(r[0]) for r in touched_rows)
                filter_sql = f"r.sku IN ({in_list})"
            else:
                filter_sql = "1 = 0"

        res = exec_sql(
            cur,
            f"""
            MERGE INTO {catalog}.dwh_detailed.dim_sku AS t
            USING (
                WITH sku_first_inn AS (
                    SELECT si.sku_id, MIN(i.inn_name) AS inn_name
                    FROM {catalog}.dwh_detailed.stg_sku_inn si
                    JOIN {catalog}.dwh_detailed.stg_inn i ON i.id = si.inn_id
                    WHERE si.is_deleted = false AND i.is_deleted = false
                    GROUP BY si.sku_id
                )
                SELECT
                    r.sku, r.sku_name, sfi.inn_name, r.manufacturer_name, r.drug_form,
                    r.category, r.is_rx, r.is_vital, r.pack_qty, r.is_active, r.is_deleted
                FROM {catalog}.dwh_detailed.stg_sku_raw r
                LEFT JOIN sku_first_inn sfi ON sfi.sku_id = r.id
                WHERE {filter_sql}
            ) AS s
            ON t.sku = s.sku
            WHEN MATCHED THEN UPDATE SET
                sku_name = s.sku_name, inn_name = s.inn_name, manufacturer_name = s.manufacturer_name,
                drug_form = s.drug_form, category = s.category, is_rx = s.is_rx,
                is_vital = s.is_vital, pack_qty = s.pack_qty, is_active = s.is_active,
                is_deleted = s.is_deleted, source_system = 'catalog',
                batch_id = {sql_str(batch_id)}, loaded_at = {loaded_ts}
            WHEN NOT MATCHED THEN INSERT (
                sku, sku_name, inn_name, manufacturer_name, drug_form, category,
                is_rx, is_vital, pack_qty, is_active, is_deleted, source_system, batch_id, loaded_at
            ) VALUES (
                s.sku, s.sku_name, s.inn_name, s.manufacturer_name, s.drug_form, s.category,
                s.is_rx, s.is_vital, s.pack_qty, s.is_active, s.is_deleted,
                'catalog', {sql_str(batch_id)}, {loaded_ts}
            )
            """,
        )
        affected += int(res[0][0]) if res and res[0] else 0

    # SCD2: dim_sku_history из событий catalog.public.sku (детерминированный valid_from из after.updated_at!)
    if "catalog.public.sku" in tset:
        existing_count = int(exec_sql(cur, f"SELECT COUNT(*) FROM {catalog}.dwh_detailed.dim_sku_history")[0][0])
        if existing_count == 0:
            # Быстрая начальная загрузка всего снимка одним MERGE INTO
            cte = batch_cte(catalog, ranges, {"catalog.public.sku"})
            res = exec_sql(
                cur,
                f"""
                MERGE INTO {catalog}.dwh_detailed.dim_sku_history AS t
                USING (
                    {cte},
                    parsed AS (
                        SELECT
                            {json_node('sku')} AS sku,
                            {json_node('sku_name')} AS sku_name,
                            {json_node('category')} AS category,
                            CAST({json_node('is_rx')} AS BOOLEAN) AS is_rx,
                            {ts_expr('updated_at')} AS valid_from,
                            op,
                            ROW_NUMBER() OVER (PARTITION BY {json_node('sku')} ORDER BY partition_id DESC, kafka_offset DESC) AS rn_bk
                        FROM batch_events
                        WHERE op <> 'd'
                    )
                    SELECT sku, sku_name, category, is_rx, valid_from
                    FROM parsed WHERE rn_bk = 1 AND sku IS NOT NULL AND valid_from IS NOT NULL
                ) AS s
                ON t.sku = s.sku AND t.valid_from = s.valid_from
                WHEN MATCHED THEN UPDATE SET
                    sku_name = s.sku_name, category = s.category, is_rx = s.is_rx,
                    batch_id = {sql_str(batch_id)}, loaded_at = {loaded_ts}
                WHEN NOT MATCHED THEN INSERT (
                    sku, sku_name, category, is_rx, valid_from, valid_to, source_system, batch_id, loaded_at
                ) VALUES (
                    s.sku, s.sku_name, s.category, s.is_rx, s.valid_from, CAST(NULL AS TIMESTAMP(6) WITH TIME ZONE),
                    'catalog', {sql_str(batch_id)}, {loaded_ts}
                )
                """,
            )
            affected += int(res[0][0]) if res and res[0] else 0
        else:
            # Последовательная SCD2-обработка в порядке kafka_offset (полностью идемпотентна при --replay!)
            cte = batch_cte(catalog, ranges, {"catalog.public.sku"})
            ev_rows = exec_sql(
                cur,
                f"""
                {cte}
                SELECT kafka_offset, op, payload
                FROM batch_events
                ORDER BY partition_id, kafka_offset
                """,
            )
            for _offset, op, payload_text in ev_rows:
                if op == "d":
                    continue
                env = json.loads(payload_text)
                if "payload" in env and "schema" in env:
                    env = env["payload"]
                after = env.get("after") or {}
                sku = after.get("sku")
                sku_name = after.get("sku_name")
                category = after.get("category")
                is_rx = bool(after.get("is_rx"))
                upd = after.get("updated_at")
                if not sku or not upd:
                    continue
                new_dt = parse_iso_ts(upd)
                new_ts_sql = sql_ts_utc(new_dt)

                # Проверяем существующие версии для этого SKU
                versions = exec_sql(
                    cur,
                    f"""
                    SELECT sku_name, category, is_rx, valid_from, valid_to
                    FROM {catalog}.dwh_detailed.dim_sku_history
                    WHERE sku = {sql_str(sku)}
                    ORDER BY valid_from
                    """,
                )
                # 1. Идемпотентность при --replay: версия с таким же valid_from уже есть -> пропускаем!
                already_exists = any(
                    (v[3].astimezone(timezone.utc) if v[3].tzinfo else v[3].replace(tzinfo=timezone.utc)) == new_dt
                    for v in versions
                )
                if already_exists:
                    continue

                # 2. Открытая версия имеет точно те же атрибуты -> новую версию не плодим!
                open_vers = [v for v in versions if v[4] is None]
                if open_vers:
                    cur_v = open_vers[-1]
                    if cur_v[0] == sku_name and cur_v[1] == category and bool(cur_v[2]) == is_rx:
                        continue
                    cur_from = cur_v[3].astimezone(timezone.utc) if cur_v[3].tzinfo else cur_v[3].replace(tzinfo=timezone.utc)
                    if new_dt <= cur_from:
                        # Защита от инверсии интервала: обновляем текущую версию на месте
                        exec_sql(
                            cur,
                            f"""
                            UPDATE {catalog}.dwh_detailed.dim_sku_history
                            SET sku_name = {sql_str(sku_name)}, category = {sql_str(category)}, is_rx = {'true' if is_rx else 'false'},
                                batch_id = {sql_str(batch_id)}, loaded_at = {loaded_ts}
                            WHERE sku = {sql_str(sku)} AND valid_to IS NULL
                            """,
                        )
                        continue
                    # Закрываем прошлую открытую версию: [old_from, new_ts)
                    exec_sql(
                        cur,
                        f"""
                        UPDATE {catalog}.dwh_detailed.dim_sku_history
                        SET valid_to = {new_ts_sql}, batch_id = {sql_str(batch_id)}, loaded_at = {loaded_ts}
                        WHERE sku = {sql_str(sku)} AND valid_to IS NULL
                        """,
                    )

                # Открываем новую версию: [new_ts, NULL)
                exec_sql(
                    cur,
                    f"""
                    INSERT INTO {catalog}.dwh_detailed.dim_sku_history
                        (sku, sku_name, category, is_rx, valid_from, valid_to, source_system, batch_id, loaded_at)
                    VALUES (
                        {sql_str(sku)}, {sql_str(sku_name)}, {sql_str(category)}, {'true' if is_rx else 'false'},
                        {new_ts_sql}, CAST(NULL AS TIMESTAMP(6) WITH TIME ZONE),
                        'catalog', {sql_str(batch_id)}, {loaded_ts}
                    )
                    """,
                )
                affected += 1

    return affected


def load_price_history(cur, catalog: str, ranges: list[dict], batch_id: str, loaded_ts: str) -> int:
    if "catalog.public.price" not in active_topics(ranges):
        return 0
    cte = batch_cte(catalog, ranges, {"catalog.public.price"})
    sql = f"""
    MERGE INTO {catalog}.dwh_detailed.dim_price_history AS t
    USING (
        {cte},
        parsed AS (
            SELECT
                {json_node('sku')} AS sku,
                {json_node('price_scope')} AS price_scope,
                {json_node('scope_bk')} AS scope_bk,
                CAST({json_node('price')} AS DECIMAL(14, 2)) AS price,
                {json_node('currency')} AS currency,
                {ts_expr('valid_from')} AS valid_from,
                {ts_expr('valid_to')} AS valid_to,
                op,
                ROW_NUMBER() OVER (
                    PARTITION BY {json_node('sku')}, {json_node('price_scope')}, {json_node('scope_bk')}, {ts_expr('valid_from')}
                    ORDER BY partition_id DESC, kafka_offset DESC
                ) AS rn_bk
            FROM batch_events
        )
        SELECT
            sku, price_scope, scope_bk, price, currency, valid_from, valid_to,
            (valid_to IS NULL) AS is_current, op
        FROM parsed
        WHERE rn_bk = 1 AND sku IS NOT NULL AND valid_from IS NOT NULL
    ) AS s
    ON t.sku = s.sku
       AND t.price_scope = s.price_scope
       AND t.scope_bk = s.scope_bk
       AND t.valid_from = s.valid_from
    WHEN MATCHED AND s.op = 'd' THEN DELETE
    WHEN MATCHED THEN UPDATE SET
        price = s.price,
        currency = s.currency,
        valid_to = s.valid_to,
        is_current = s.is_current,
        source_system = 'catalog',
        batch_id = {sql_str(batch_id)},
        loaded_at = {loaded_ts}
    WHEN NOT MATCHED AND s.op <> 'd' THEN INSERT (
        sku, price_scope, scope_bk, price, currency, valid_from, valid_to, is_current,
        source_system, batch_id, loaded_at
    ) VALUES (
        s.sku, s.price_scope, s.scope_bk, s.price, s.currency, s.valid_from, s.valid_to, s.is_current,
        'catalog', {sql_str(batch_id)}, {loaded_ts}
    )
    """
    res = exec_sql(cur, sql)
    return int(res[0][0]) if res and res[0] else 0


def load_sales(cur, catalog: str, ranges: list[dict], batch_id: str, loaded_ts: str) -> int:
    tset = active_topics(ranges)
    if not (tset & {"pos.public.receipt", "pos.public.receipt_line"}):
        return 0

    affected = 0
    touched_topics = []

    if "pos.public.receipt" in tset:
        touched_topics.append("pos.public.receipt")
        cte = batch_cte(catalog, ranges, {"pos.public.receipt"})
        exec_sql(
            cur,
            f"""
            MERGE INTO {catalog}.dwh_detailed.stg_receipt_header AS t
            USING (
                {cte},
                parsed AS (
                    SELECT
                        {json_node('receipt_bk')} AS receipt_bk,
                        {json_node('pharmacy_bk')} AS pharmacy_bk,
                        {json_node('customer_bk')} AS customer_bk,
                        {ts_expr('receipt_dt')} AS receipt_dt,
                        {json_node('doc_type')} AS doc_type,
                        {json_node('parent_receipt_bk')} AS parent_receipt_bk,
                        {json_node('currency')} AS currency,
                        (op = 'd') AS is_deleted,
                        {ts_expr('updated_at')} AS updated_at,
                        ROW_NUMBER() OVER (PARTITION BY {json_node('receipt_bk')} ORDER BY partition_id DESC, kafka_offset DESC) AS rn_bk
                    FROM batch_events
                )
                SELECT * FROM parsed WHERE rn_bk = 1 AND receipt_bk IS NOT NULL
            ) AS s
            ON t.receipt_bk = s.receipt_bk
            WHEN MATCHED THEN UPDATE SET
                pharmacy_bk = s.pharmacy_bk, customer_bk = s.customer_bk, receipt_dt = s.receipt_dt,
                doc_type = s.doc_type, parent_receipt_bk = s.parent_receipt_bk, currency = s.currency,
                is_deleted = s.is_deleted, batch_id = {sql_str(batch_id)},
                updated_at = COALESCE(s.updated_at, {loaded_ts})
            WHEN NOT MATCHED THEN INSERT (
                receipt_bk, pharmacy_bk, customer_bk, receipt_dt, doc_type, parent_receipt_bk,
                currency, is_deleted, batch_id, updated_at
            ) VALUES (
                s.receipt_bk, s.pharmacy_bk, s.customer_bk, s.receipt_dt, s.doc_type, s.parent_receipt_bk,
                s.currency, s.is_deleted, {sql_str(batch_id)}, COALESCE(s.updated_at, {loaded_ts})
            )
            """,
        )

    if "pos.public.receipt_line" in tset:
        touched_topics.append("pos.public.receipt_line")
        cte = batch_cte(catalog, ranges, {"pos.public.receipt_line"})
        exec_sql(
            cur,
            f"""
            MERGE INTO {catalog}.dwh_detailed.stg_receipt_line AS t
            USING (
                {cte},
                parsed AS (
                    SELECT
                        {json_node('receipt_bk')} AS receipt_bk,
                        CAST({json_node('line_no')} AS INTEGER) AS line_no,
                        {json_node('sku')} AS sku,
                        {json_node('batch_bk')} AS batch_bk,
                        CAST({json_node('quantity')} AS DECIMAL(12, 3)) AS quantity,
                        CAST({json_node('unit_price')} AS DECIMAL(14, 2)) AS unit_price,
                        CAST({json_node('line_discount')} AS DECIMAL(14, 2)) AS line_discount,
                        CAST({json_node('line_amount')} AS DECIMAL(14, 2)) AS line_amount,
                        CAST({json_node('is_rx_snapshot')} AS BOOLEAN) AS is_rx_snapshot,
                        {json_node('sku_name_snapshot')} AS sku_name_snapshot,
                        (op = 'd') AS is_deleted,
                        {ts_expr('updated_at')} AS updated_at,
                        ROW_NUMBER() OVER (
                            PARTITION BY {json_node('receipt_bk')}, CAST({json_node('line_no')} AS INTEGER)
                            ORDER BY partition_id DESC, kafka_offset DESC
                        ) AS rn_bk
                    FROM batch_events
                )
                SELECT * FROM parsed WHERE rn_bk = 1 AND receipt_bk IS NOT NULL AND line_no IS NOT NULL
            ) AS s
            ON t.receipt_bk = s.receipt_bk AND t.line_no = s.line_no
            WHEN MATCHED THEN UPDATE SET
                sku = s.sku, batch_bk = s.batch_bk, quantity = s.quantity, unit_price = s.unit_price,
                line_discount = s.line_discount, line_amount = s.line_amount,
                is_rx_snapshot = s.is_rx_snapshot, sku_name_snapshot = s.sku_name_snapshot,
                is_deleted = s.is_deleted, batch_id = {sql_str(batch_id)},
                updated_at = COALESCE(s.updated_at, {loaded_ts})
            WHEN NOT MATCHED THEN INSERT (
                receipt_bk, line_no, sku, batch_bk, quantity, unit_price, line_discount, line_amount,
                is_rx_snapshot, sku_name_snapshot, is_deleted, batch_id, updated_at
            ) VALUES (
                s.receipt_bk, s.line_no, s.sku, s.batch_bk, s.quantity, s.unit_price, s.line_discount, s.line_amount,
                s.is_rx_snapshot, s.sku_name_snapshot, s.is_deleted, {sql_str(batch_id)}, COALESCE(s.updated_at, {loaded_ts})
            )
            """,
        )

    # Пересобираем fact_sale_line ТОЛЬКО для receipt_bk, затронутых в этом батче!
    cte = batch_cte(catalog, ranges, set(touched_topics))
    res = exec_sql(
        cur,
        f"""
        MERGE INTO {catalog}.dwh_detailed.fact_sale_line AS t
        USING (
            {cte},
            touched AS (
                SELECT DISTINCT {json_node('receipt_bk')} AS receipt_bk
                FROM batch_events
                WHERE {json_node('receipt_bk')} IS NOT NULL
            )
            SELECT
                l.receipt_bk, l.line_no, l.sku, l.batch_bk,
                l.quantity, l.unit_price, l.line_discount, l.line_amount,
                l.is_rx_snapshot, l.sku_name_snapshot,
                h.pharmacy_bk, h.customer_bk, h.receipt_dt, h.doc_type, h.parent_receipt_bk, h.currency,
                (l.is_deleted OR h.is_deleted) AS is_deleted
            FROM touched tc
            JOIN {catalog}.dwh_detailed.stg_receipt_line l ON l.receipt_bk = tc.receipt_bk
            JOIN {catalog}.dwh_detailed.stg_receipt_header h ON h.receipt_bk = tc.receipt_bk
        ) AS s
        ON t.receipt_bk = s.receipt_bk AND t.line_no = s.line_no
        WHEN MATCHED AND s.is_deleted THEN DELETE
        WHEN MATCHED THEN UPDATE SET
            sku = s.sku, batch_bk = s.batch_bk, quantity = s.quantity, unit_price = s.unit_price,
            line_discount = s.line_discount, line_amount = s.line_amount,
            is_rx_snapshot = s.is_rx_snapshot, sku_name_snapshot = s.sku_name_snapshot,
            pharmacy_bk = s.pharmacy_bk, customer_bk = s.customer_bk, receipt_dt = s.receipt_dt,
            doc_type = s.doc_type, parent_receipt_bk = s.parent_receipt_bk, currency = s.currency,
            source_system = 'pos', batch_id = {sql_str(batch_id)}, loaded_at = {loaded_ts}
        WHEN NOT MATCHED AND NOT s.is_deleted THEN INSERT (
            receipt_bk, line_no, sku, batch_bk, quantity, unit_price, line_discount, line_amount,
            is_rx_snapshot, sku_name_snapshot, pharmacy_bk, customer_bk, receipt_dt, doc_type,
            parent_receipt_bk, currency, source_system, batch_id, loaded_at
        ) VALUES (
            s.receipt_bk, s.line_no, s.sku, s.batch_bk, s.quantity, s.unit_price, s.line_discount, s.line_amount,
            s.is_rx_snapshot, s.sku_name_snapshot, s.pharmacy_bk, s.customer_bk, s.receipt_dt, s.doc_type,
            s.parent_receipt_bk, s.currency, 'pos', {sql_str(batch_id)}, {loaded_ts}
        )
        """,
    )
    affected += int(res[0][0]) if res and res[0] else 0
    return affected


def load_purchases(cur, catalog: str, ranges: list[dict], batch_id: str, loaded_ts: str) -> int:
    if "wms.public.purchase_line" not in active_topics(ranges):
        return 0
    cte = batch_cte(catalog, ranges, {"wms.public.purchase_line"})
    sql = f"""
    MERGE INTO {catalog}.dwh_detailed.fact_purchase_line AS t
    USING (
        {cte},
        parsed AS (
            SELECT
                {json_node('purchase_bk')} AS purchase_bk,
                CAST({json_node('line_no')} AS INTEGER) AS line_no,
                {json_node('supplier_bk')} AS supplier_bk,
                {json_node('dc_bk')} AS dc_bk,
                {json_node('sku')} AS sku,
                {json_node('batch_bk')} AS batch_bk,
                {ts_expr('ordered_at')} AS ordered_at,
                {ts_expr('received_at')} AS received_at,
                CAST({json_node('quantity')} AS DECIMAL(12, 3)) AS quantity,
                CAST({json_node('unit_cost')} AS DECIMAL(14, 2)) AS unit_cost,
                CAST({json_node('line_cost')} AS DECIMAL(14, 2)) AS line_cost,
                {json_node('currency')} AS currency,
                op,
                ROW_NUMBER() OVER (
                    PARTITION BY {json_node('purchase_bk')}, CAST({json_node('line_no')} AS INTEGER)
                    ORDER BY partition_id DESC, kafka_offset DESC
                ) AS rn_bk
            FROM batch_events
        )
        SELECT * FROM parsed WHERE rn_bk = 1 AND purchase_bk IS NOT NULL AND line_no IS NOT NULL
    ) AS s
    ON t.purchase_bk = s.purchase_bk AND t.line_no = s.line_no
    WHEN MATCHED AND s.op = 'd' THEN DELETE
    WHEN MATCHED THEN UPDATE SET
        supplier_bk = s.supplier_bk, dc_bk = s.dc_bk, sku = s.sku, batch_bk = s.batch_bk,
        ordered_at = s.ordered_at, received_at = s.received_at, quantity = s.quantity,
        unit_cost = s.unit_cost, line_cost = s.line_cost, currency = s.currency,
        source_system = 'wms', batch_id = {sql_str(batch_id)}, loaded_at = {loaded_ts}
    WHEN NOT MATCHED AND s.op <> 'd' THEN INSERT (
        purchase_bk, line_no, supplier_bk, dc_bk, sku, batch_bk, ordered_at, received_at,
        quantity, unit_cost, line_cost, currency, source_system, batch_id, loaded_at
    ) VALUES (
        s.purchase_bk, s.line_no, s.supplier_bk, s.dc_bk, s.sku, s.batch_bk, s.ordered_at, s.received_at,
        s.quantity, s.unit_cost, s.line_cost, s.currency, 'wms', {sql_str(batch_id)}, {loaded_ts}
    )
    """
    res = exec_sql(cur, sql)
    return int(res[0][0]) if res and res[0] else 0


def load_movements(cur, catalog: str, ranges: list[dict], batch_id: str, loaded_ts: str) -> int:
    if "wms.public.movement" not in active_topics(ranges):
        return 0
    cte = batch_cte(catalog, ranges, {"wms.public.movement"})
    sql = f"""
    MERGE INTO {catalog}.dwh_detailed.fact_movement AS t
    USING (
        {cte},
        parsed AS (
            SELECT
                {json_node('movement_bk')} AS movement_bk,
                {json_node('batch_bk')} AS batch_bk,
                {json_node('sku')} AS sku,
                {json_node('movement_type')} AS movement_type,
                {json_node('src_type')} AS src_type,
                {json_node('src_bk')} AS src_bk,
                {json_node('dst_type')} AS dst_type,
                {json_node('dst_bk')} AS dst_bk,
                CAST({json_node('qty')} AS DECIMAL(12, 3)) AS qty,
                {ts_expr('dispatched_at')} AS dispatched_at,
                {ts_expr('moved_at')} AS moved_at,
                op,
                ROW_NUMBER() OVER (PARTITION BY {json_node('movement_bk')} ORDER BY partition_id DESC, kafka_offset DESC) AS rn_bk
            FROM batch_events
        )
        SELECT * FROM parsed WHERE rn_bk = 1 AND movement_bk IS NOT NULL
    ) AS s
    ON t.movement_bk = s.movement_bk
    WHEN MATCHED AND s.op = 'd' THEN DELETE
    WHEN MATCHED THEN UPDATE SET
        batch_bk = s.batch_bk, sku = s.sku, movement_type = s.movement_type,
        src_type = s.src_type, src_bk = s.src_bk, dst_type = s.dst_type, dst_bk = s.dst_bk,
        qty = s.qty, dispatched_at = s.dispatched_at, moved_at = s.moved_at,
        source_system = 'wms', batch_id = {sql_str(batch_id)}, loaded_at = {loaded_ts}
    WHEN NOT MATCHED AND s.op <> 'd' THEN INSERT (
        movement_bk, batch_bk, sku, movement_type, src_type, src_bk, dst_type, dst_bk,
        qty, dispatched_at, moved_at, source_system, batch_id, loaded_at
    ) VALUES (
        s.movement_bk, s.batch_bk, s.sku, s.movement_type, s.src_type, s.src_bk, s.dst_type, s.dst_bk,
        s.qty, s.dispatched_at, s.moved_at, 'wms', {sql_str(batch_id)}, {loaded_ts}
    )
    """
    res = exec_sql(cur, sql)
    return int(res[0][0]) if res and res[0] else 0


def advance_watermarks(cur, catalog: str, ranges: list[dict], now_ts: str):
    if not ranges:
        return
    vals = ", ".join(
        f"({sql_str(r['topic'])}, {int(r['partition'])}, {int(r['end_offset'])})"
        for r in ranges
    )
    sql = f"""
    MERGE INTO {catalog}.dwh_detailed.meta_watermarks AS t
    USING (
        SELECT * FROM (VALUES {vals}) AS v(topic, partition_id, next_offset)
    ) AS s
    ON t.topic = s.topic AND t.partition_id = s.partition_id
    WHEN MATCHED THEN UPDATE SET
        next_offset = GREATEST(t.next_offset, s.next_offset),
        updated_at = {now_ts}
    WHEN NOT MATCHED THEN INSERT (topic, partition_id, next_offset, updated_at)
    VALUES (s.topic, s.partition_id, s.next_offset, {now_ts})
    """
    exec_sql(cur, sql)


def main():
    parser = argparse.ArgumentParser(description="Incremental DDS Loader (Trino + Iceberg)")
    parser.add_argument("--batch-id", dest="batch_id", default=None, help="Explicit batch_id (optional)")
    parser.add_argument("--replay", action="store_true", help="Replay saved offsets range for --batch-id")
    args = parser.parse_args()

    if args.replay and not args.batch_id:
        print("[load-dds] ERROR: --replay requires --batch-id", file=sys.stderr)
        sys.exit(2)

    host = os.getenv("TRINO_HOST", "localhost")
    port = int(os.getenv("TRINO_PORT", "8080"))
    user = os.getenv("TRINO_USER", "admin")
    catalog = os.getenv("TRINO_CATALOG", "iceberg")

    t_start = time.monotonic()
    started_dt = datetime.now(timezone.utc)
    loaded_ts = sql_ts_utc(started_dt)

    conn = trino.dbapi.connect(host=host, port=port, user=user, catalog=catalog)
    cur = conn.cursor()

    try:
        if args.replay:
            batch_id = args.batch_id
            existing = exec_sql(
                cur,
                f"SELECT offsets_json, status FROM {catalog}.dwh_detailed.meta_load_batches WHERE batch_id = {sql_str(batch_id)}",
            )
            if not existing:
                raise RuntimeError(f"batch_id '{batch_id}' not found in meta_load_batches for replay")
            offsets_json = existing[0][0]
            ranges = json.loads(offsets_json)
            print(f"[load-dds] REPLAY batch_id={batch_id} ranges={len(ranges)}")
        else:
            batch_id = args.batch_id or f"batch-{uuid.uuid4().hex[:12]}"
            dup = exec_sql(
                cur,
                f"SELECT status FROM {catalog}.dwh_detailed.meta_load_batches WHERE batch_id = {sql_str(batch_id)}",
            )
            if dup:
                raise RuntimeError(
                    f"batch_id '{batch_id}' already exists (status={dup[0][0]}). Use --replay to reprocess it."
                )
            watermarks = get_watermarks(cur, catalog)
            max_offsets = get_raw_max_offsets(cur, catalog)
            ranges = compute_new_ranges(watermarks, max_offsets)
            offsets_json = json.dumps(ranges, ensure_ascii=False)
            print(f"[load-dds] LOAD batch_id={batch_id} ranges={len(ranges)}")

            exec_sql(
                cur,
                f"""
                INSERT INTO {catalog}.dwh_detailed.meta_load_batches
                    (batch_id, offsets_json, status, events_count, started_at, finished_at, is_replay, last_replay_at)
                VALUES (
                    {sql_str(batch_id)}, {sql_str(offsets_json)}, 'running', 0,
                    {loaded_ts}, CAST(NULL AS TIMESTAMP(6) WITH TIME ZONE), false,
                    CAST(NULL AS TIMESTAMP(6) WITH TIME ZONE)
                )
                """,
            )

        events_count = count_events_in_ranges(cur, catalog, ranges)
        stats = {}
        if ranges and events_count > 0:
            stats["dim_pharmacy"] = load_dim_pharmacy(cur, catalog, ranges, batch_id, loaded_ts)
            stats["dim_supplier"] = load_dim_supplier(cur, catalog, ranges, batch_id, loaded_ts)
            stats["dim_distribution_center"] = load_dim_dc(cur, catalog, ranges, batch_id, loaded_ts)
            stats["dim_batch"] = load_dim_batch(cur, catalog, ranges, batch_id, loaded_ts)
            stats["dim_customer"] = load_customers(cur, catalog, ranges, batch_id, loaded_ts)
            stats["dim_sku_and_history"] = load_skus_and_history(cur, catalog, ranges, batch_id, loaded_ts)
            stats["dim_price_history"] = load_price_history(cur, catalog, ranges, batch_id, loaded_ts)
            stats["fact_sale_line"] = load_sales(cur, catalog, ranges, batch_id, loaded_ts)
            stats["fact_purchase_line"] = load_purchases(cur, catalog, ranges, batch_id, loaded_ts)
            stats["fact_movement"] = load_movements(cur, catalog, ranges, batch_id, loaded_ts)

        finished_ts = sql_ts_utc(datetime.now(timezone.utc))
        if args.replay:
            exec_sql(
                cur,
                f"""
                UPDATE {catalog}.dwh_detailed.meta_load_batches
                SET status = 'success', is_replay = true, last_replay_at = {finished_ts}
                WHERE batch_id = {sql_str(batch_id)}
                """,
            )
        else:
            advance_watermarks(cur, catalog, ranges, finished_ts)
            exec_sql(
                cur,
                f"""
                UPDATE {catalog}.dwh_detailed.meta_load_batches
                SET status = 'success', events_count = {events_count}, finished_at = {finished_ts}
                WHERE batch_id = {sql_str(batch_id)}
                """,
            )

        elapsed = time.monotonic() - t_start
        summary = {
            "batch_id": batch_id,
            "mode": "replay" if args.replay else "load",
            "status": "success",
            "events_count": events_count,
            "ranges_count": len(ranges),
            "offsets_json": offsets_json,
            "rows_affected": stats,
            "elapsed_sec": round(elapsed, 2),
        }
        print(json.dumps(summary, ensure_ascii=False, indent=2))
    except Exception as exc:
        print(f"[load-dds] ERROR: {exc}", file=sys.stderr)
        try:
            if not args.replay and "batch_id" in locals():
                exec_sql(
                    cur,
                    f"UPDATE {catalog}.dwh_detailed.meta_load_batches SET status = 'failed' WHERE batch_id = {sql_str(batch_id)}",
                )
        except Exception:
            pass
        sys.exit(1)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
