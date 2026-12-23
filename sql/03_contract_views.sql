-- Публичный контракт DDS: 13 представлений строго по hw02_contract.yaml
CREATE SCHEMA IF NOT EXISTS iceberg.contract_dwh
WITH (location = 's3://warehouse/contract_dwh/');

-- 1. v_sale_line (маскирование customer_bk после soft delete клиента)
CREATE OR REPLACE VIEW iceberg.contract_dwh.v_sale_line AS
SELECT
    f.receipt_bk,
    f.line_no,
    f.sku,
    f.batch_bk,
    f.quantity,
    f.unit_price,
    f.line_discount,
    f.line_amount,
    f.is_rx_snapshot,
    f.sku_name_snapshot,
    f.pharmacy_bk,
    CASE
        WHEN COALESCE(c.is_deleted, false) THEN CAST(NULL AS VARCHAR)
        ELSE f.customer_bk
    END AS customer_bk,
    f.receipt_dt,
    f.doc_type,
    f.parent_receipt_bk,
    f.currency
FROM iceberg.dwh_detailed.fact_sale_line f
LEFT JOIN iceberg.dwh_detailed.dim_customer c
    ON c.customer_bk = f.customer_bk;

-- 2. v_purchase_line
CREATE OR REPLACE VIEW iceberg.contract_dwh.v_purchase_line AS
SELECT
    purchase_bk,
    line_no,
    supplier_bk,
    dc_bk,
    sku,
    batch_bk,
    ordered_at,
    received_at,
    quantity,
    unit_cost,
    line_cost,
    currency
FROM iceberg.dwh_detailed.fact_purchase_line;

-- 3. v_movement (маскирование dst_bk, если получатель — удалённый клиент)
CREATE OR REPLACE VIEW iceberg.contract_dwh.v_movement AS
SELECT
    m.movement_bk,
    m.batch_bk,
    m.sku,
    m.movement_type,
    m.src_type,
    m.src_bk,
    m.dst_type,
    CASE
        WHEN m.dst_type = 'customer' AND COALESCE(c.is_deleted, false) THEN CAST(NULL AS VARCHAR)
        ELSE m.dst_bk
    END AS dst_bk,
    m.qty,
    m.dispatched_at,
    m.moved_at
FROM iceberg.dwh_detailed.fact_movement m
LEFT JOIN iceberg.dwh_detailed.dim_customer c
    ON m.dst_type = 'customer' AND c.customer_bk = m.dst_bk;

-- 4. v_sku (без soft-deleted)
CREATE OR REPLACE VIEW iceberg.contract_dwh.v_sku AS
SELECT
    sku,
    sku_name,
    inn_name,
    manufacturer_name,
    drug_form,
    category,
    is_rx,
    is_vital,
    pack_qty,
    is_active
FROM iceberg.dwh_detailed.dim_sku
WHERE is_deleted = false;

-- 5. v_customer (без soft-deleted и без PII)
CREATE OR REPLACE VIEW iceberg.contract_dwh.v_customer AS
SELECT
    customer_bk,
    birth_year,
    sex,
    city,
    region,
    loyalty_level,
    marketing_opt_in,
    registered_at
FROM iceberg.dwh_detailed.dim_customer
WHERE is_deleted = false;

-- 6. v_pharmacy
CREATE OR REPLACE VIEW iceberg.contract_dwh.v_pharmacy AS
SELECT
    pharmacy_bk,
    pharmacy_name,
    region,
    city,
    address,
    opened_at,
    closed_at,
    is_active
FROM iceberg.dwh_detailed.dim_pharmacy;

-- 7. v_batch
CREATE OR REPLACE VIEW iceberg.contract_dwh.v_batch AS
SELECT
    batch_bk,
    sku,
    series_no,
    manufactured_date,
    expiry_date,
    received_at
FROM iceberg.dwh_detailed.dim_batch;

-- 8. v_supplier
CREATE OR REPLACE VIEW iceberg.contract_dwh.v_supplier AS
SELECT
    supplier_bk,
    supplier_name,
    country,
    is_active
FROM iceberg.dwh_detailed.dim_supplier;

-- 9. v_distribution_center
CREATE OR REPLACE VIEW iceberg.contract_dwh.v_distribution_center AS
SELECT
    dc_bk,
    dc_name,
    region,
    city,
    is_active
FROM iceberg.dwh_detailed.dim_distribution_center;

-- 10. v_price_history
CREATE OR REPLACE VIEW iceberg.contract_dwh.v_price_history AS
SELECT
    sku,
    price_scope,
    scope_bk,
    price,
    currency,
    valid_from,
    valid_to,
    is_current
FROM iceberg.dwh_detailed.dim_price_history;

-- 11. v_sku_history
CREATE OR REPLACE VIEW iceberg.contract_dwh.v_sku_history AS
SELECT
    sku,
    sku_name,
    category,
    is_rx,
    valid_from,
    valid_to
FROM iceberg.dwh_detailed.dim_sku_history;

-- 12. v_cdc_events (читает raw в S3, дедупликация по topic/partition/offset)
CREATE OR REPLACE VIEW iceberg.contract_dwh.v_cdc_events AS
WITH ranked AS (
    SELECT
        source_system,
        source_table,
        event_key,
        op,
        topic,
        partition_id,
        kafka_offset,
        ingested_at,
        ROW_NUMBER() OVER (
            PARTITION BY topic, partition_id, kafka_offset
            ORDER BY ingested_at DESC
        ) AS rn
    FROM iceberg.raw.cdc_events
)
SELECT
    source_system,
    source_table,
    event_key,
    op,
    topic,
    partition_id,
    kafka_offset,
    ingested_at
FROM ranked
WHERE rn = 1;

-- 13. v_load_batches (ровно 1 строка на batch_id)
CREATE OR REPLACE VIEW iceberg.contract_dwh.v_load_batches AS
SELECT
    batch_id,
    offsets_json,
    status
FROM iceberg.dwh_detailed.meta_load_batches;
