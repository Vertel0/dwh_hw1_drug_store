-- Детальный слой хранилища (DDS) — Dimensional Modeling (fact_* / dim_*)
-- Таблицы Apache Iceberg в бакете S3/MinIO: s3://warehouse/dwh_detailed/
CREATE SCHEMA IF NOT EXISTS iceberg.dwh_detailed
WITH (location = 's3://warehouse/dwh_detailed/');

-- =============================================================================
-- 1. Таблицы фактов (партиционированы по месяцу бизнес-даты)
-- =============================================================================

CREATE TABLE IF NOT EXISTS iceberg.dwh_detailed.fact_sale_line (
    receipt_bk VARCHAR NOT NULL,
    line_no INTEGER NOT NULL,
    sku VARCHAR NOT NULL,
    batch_bk VARCHAR NOT NULL,
    quantity DECIMAL(12, 3) NOT NULL,
    unit_price DECIMAL(14, 2) NOT NULL,
    line_discount DECIMAL(14, 2) NOT NULL,
    line_amount DECIMAL(14, 2) NOT NULL,
    is_rx_snapshot BOOLEAN NOT NULL,
    sku_name_snapshot VARCHAR NOT NULL,
    pharmacy_bk VARCHAR NOT NULL,
    customer_bk VARCHAR,
    receipt_dt TIMESTAMP(6) WITH TIME ZONE NOT NULL,
    doc_type VARCHAR NOT NULL,
    parent_receipt_bk VARCHAR,
    currency VARCHAR NOT NULL,
    source_system VARCHAR NOT NULL,
    batch_id VARCHAR NOT NULL,
    loaded_at TIMESTAMP(6) WITH TIME ZONE NOT NULL
)
WITH (
    format = 'PARQUET',
    partitioning = ARRAY['month(receipt_dt)'],
    sorted_by = ARRAY['pharmacy_bk', 'receipt_dt']
);

CREATE TABLE IF NOT EXISTS iceberg.dwh_detailed.fact_purchase_line (
    purchase_bk VARCHAR NOT NULL,
    line_no INTEGER NOT NULL,
    supplier_bk VARCHAR NOT NULL,
    dc_bk VARCHAR NOT NULL,
    sku VARCHAR NOT NULL,
    batch_bk VARCHAR,
    ordered_at TIMESTAMP(6) WITH TIME ZONE NOT NULL,
    received_at TIMESTAMP(6) WITH TIME ZONE,
    quantity DECIMAL(12, 3) NOT NULL,
    unit_cost DECIMAL(14, 2) NOT NULL,
    line_cost DECIMAL(14, 2) NOT NULL,
    currency VARCHAR NOT NULL,
    source_system VARCHAR NOT NULL,
    batch_id VARCHAR NOT NULL,
    loaded_at TIMESTAMP(6) WITH TIME ZONE NOT NULL
)
WITH (
    format = 'PARQUET',
    partitioning = ARRAY['month(ordered_at)'],
    sorted_by = ARRAY['supplier_bk', 'ordered_at']
);

CREATE TABLE IF NOT EXISTS iceberg.dwh_detailed.fact_movement (
    movement_bk VARCHAR NOT NULL,
    batch_bk VARCHAR NOT NULL,
    sku VARCHAR NOT NULL,
    movement_type VARCHAR NOT NULL,
    src_type VARCHAR,
    src_bk VARCHAR,
    dst_type VARCHAR,
    dst_bk VARCHAR,
    qty DECIMAL(12, 3) NOT NULL,
    dispatched_at TIMESTAMP(6) WITH TIME ZONE,
    moved_at TIMESTAMP(6) WITH TIME ZONE NOT NULL,
    source_system VARCHAR NOT NULL,
    batch_id VARCHAR NOT NULL,
    loaded_at TIMESTAMP(6) WITH TIME ZONE NOT NULL
)
WITH (
    format = 'PARQUET',
    partitioning = ARRAY['month(moved_at)'],
    sorted_by = ARRAY['batch_bk', 'moved_at']
);

-- =============================================================================
-- 2. Измерения SCD Type 1 (небольшие — без партиционирования, чтобы избежать small files)
-- =============================================================================

CREATE TABLE IF NOT EXISTS iceberg.dwh_detailed.dim_sku (
    sku VARCHAR NOT NULL,
    sku_name VARCHAR NOT NULL,
    inn_name VARCHAR,
    manufacturer_name VARCHAR NOT NULL,
    drug_form VARCHAR,
    category VARCHAR NOT NULL,
    is_rx BOOLEAN NOT NULL,
    is_vital BOOLEAN NOT NULL,
    pack_qty DECIMAL(10, 2) NOT NULL,
    is_active BOOLEAN NOT NULL,
    is_deleted BOOLEAN NOT NULL,
    source_system VARCHAR NOT NULL,
    batch_id VARCHAR NOT NULL,
    loaded_at TIMESTAMP(6) WITH TIME ZONE NOT NULL
)
WITH (
    format = 'PARQUET',
    sorted_by = ARRAY['sku']
);

CREATE TABLE IF NOT EXISTS iceberg.dwh_detailed.dim_customer (
    customer_bk VARCHAR NOT NULL,
    birth_year INTEGER,
    sex VARCHAR,
    city VARCHAR,
    region VARCHAR,
    loyalty_level VARCHAR,
    marketing_opt_in BOOLEAN NOT NULL,
    registered_at TIMESTAMP(6) WITH TIME ZONE NOT NULL,
    is_deleted BOOLEAN NOT NULL,
    anonymized_at TIMESTAMP(6) WITH TIME ZONE,
    source_system VARCHAR NOT NULL,
    batch_id VARCHAR NOT NULL,
    loaded_at TIMESTAMP(6) WITH TIME ZONE NOT NULL
)
WITH (
    format = 'PARQUET',
    sorted_by = ARRAY['customer_bk']
);

CREATE TABLE IF NOT EXISTS iceberg.dwh_detailed.dim_pharmacy (
    pharmacy_bk VARCHAR NOT NULL,
    pharmacy_name VARCHAR NOT NULL,
    region VARCHAR NOT NULL,
    city VARCHAR NOT NULL,
    address VARCHAR NOT NULL,
    opened_at DATE NOT NULL,
    closed_at DATE,
    is_active BOOLEAN NOT NULL,
    source_system VARCHAR NOT NULL,
    batch_id VARCHAR NOT NULL,
    loaded_at TIMESTAMP(6) WITH TIME ZONE NOT NULL
)
WITH (
    format = 'PARQUET',
    sorted_by = ARRAY['pharmacy_bk']
);

CREATE TABLE IF NOT EXISTS iceberg.dwh_detailed.dim_batch (
    batch_bk VARCHAR NOT NULL,
    sku VARCHAR NOT NULL,
    series_no VARCHAR NOT NULL,
    manufactured_date DATE NOT NULL,
    expiry_date DATE NOT NULL,
    received_at TIMESTAMP(6) WITH TIME ZONE NOT NULL,
    source_system VARCHAR NOT NULL,
    batch_id VARCHAR NOT NULL,
    loaded_at TIMESTAMP(6) WITH TIME ZONE NOT NULL
)
WITH (
    format = 'PARQUET',
    sorted_by = ARRAY['batch_bk']
);

CREATE TABLE IF NOT EXISTS iceberg.dwh_detailed.dim_supplier (
    supplier_bk VARCHAR NOT NULL,
    supplier_name VARCHAR NOT NULL,
    country VARCHAR NOT NULL,
    is_active BOOLEAN NOT NULL,
    source_system VARCHAR NOT NULL,
    batch_id VARCHAR NOT NULL,
    loaded_at TIMESTAMP(6) WITH TIME ZONE NOT NULL
)
WITH (
    format = 'PARQUET',
    sorted_by = ARRAY['supplier_bk']
);

CREATE TABLE IF NOT EXISTS iceberg.dwh_detailed.dim_distribution_center (
    dc_bk VARCHAR NOT NULL,
    dc_name VARCHAR NOT NULL,
    region VARCHAR NOT NULL,
    city VARCHAR NOT NULL,
    is_active BOOLEAN NOT NULL,
    source_system VARCHAR NOT NULL,
    batch_id VARCHAR NOT NULL,
    loaded_at TIMESTAMP(6) WITH TIME ZONE NOT NULL
)
WITH (
    format = 'PARQUET',
    sorted_by = ARRAY['dc_bk']
);

-- =============================================================================
-- 3. Исторические измерения SCD Type 2 (интервалы [valid_from, valid_to))
-- =============================================================================

CREATE TABLE IF NOT EXISTS iceberg.dwh_detailed.dim_sku_history (
    sku VARCHAR NOT NULL,
    sku_name VARCHAR NOT NULL,
    category VARCHAR NOT NULL,
    is_rx BOOLEAN NOT NULL,
    valid_from TIMESTAMP(6) WITH TIME ZONE NOT NULL,
    valid_to TIMESTAMP(6) WITH TIME ZONE,
    source_system VARCHAR NOT NULL,
    batch_id VARCHAR NOT NULL,
    loaded_at TIMESTAMP(6) WITH TIME ZONE NOT NULL
)
WITH (
    format = 'PARQUET',
    sorted_by = ARRAY['sku', 'valid_from']
);

CREATE TABLE IF NOT EXISTS iceberg.dwh_detailed.dim_price_history (
    sku VARCHAR NOT NULL,
    price_scope VARCHAR NOT NULL,
    scope_bk VARCHAR NOT NULL,
    price DECIMAL(14, 2) NOT NULL,
    currency VARCHAR NOT NULL,
    valid_from TIMESTAMP(6) WITH TIME ZONE NOT NULL,
    valid_to TIMESTAMP(6) WITH TIME ZONE,
    is_current BOOLEAN NOT NULL,
    source_system VARCHAR NOT NULL,
    batch_id VARCHAR NOT NULL,
    loaded_at TIMESTAMP(6) WITH TIME ZONE NOT NULL
)
WITH (
    format = 'PARQUET',
    sorted_by = ARRAY['sku', 'price_scope', 'scope_bk', 'valid_from']
);

-- =============================================================================
-- 4. Staging-таблицы для безопасной склейки многотабличных сущностей в дельте
-- =============================================================================

CREATE TABLE IF NOT EXISTS iceberg.dwh_detailed.stg_receipt_header (
    receipt_bk VARCHAR NOT NULL,
    pharmacy_bk VARCHAR NOT NULL,
    customer_bk VARCHAR,
    receipt_dt TIMESTAMP(6) WITH TIME ZONE NOT NULL,
    doc_type VARCHAR NOT NULL,
    parent_receipt_bk VARCHAR,
    currency VARCHAR NOT NULL,
    is_deleted BOOLEAN NOT NULL,
    batch_id VARCHAR NOT NULL,
    updated_at TIMESTAMP(6) WITH TIME ZONE NOT NULL
)
WITH (
    format = 'PARQUET',
    sorted_by = ARRAY['receipt_bk']
);

CREATE TABLE IF NOT EXISTS iceberg.dwh_detailed.stg_receipt_line (
    receipt_bk VARCHAR NOT NULL,
    line_no INTEGER NOT NULL,
    sku VARCHAR NOT NULL,
    batch_bk VARCHAR NOT NULL,
    quantity DECIMAL(12, 3) NOT NULL,
    unit_price DECIMAL(14, 2) NOT NULL,
    line_discount DECIMAL(14, 2) NOT NULL,
    line_amount DECIMAL(14, 2) NOT NULL,
    is_rx_snapshot BOOLEAN NOT NULL,
    sku_name_snapshot VARCHAR NOT NULL,
    is_deleted BOOLEAN NOT NULL,
    batch_id VARCHAR NOT NULL,
    updated_at TIMESTAMP(6) WITH TIME ZONE NOT NULL
)
WITH (
    format = 'PARQUET',
    sorted_by = ARRAY['receipt_bk', 'line_no']
);

CREATE TABLE IF NOT EXISTS iceberg.dwh_detailed.stg_consent (
    id BIGINT NOT NULL,
    customer_bk VARCHAR NOT NULL,
    consent_type VARCHAR NOT NULL,
    status VARCHAR NOT NULL,
    is_deleted BOOLEAN NOT NULL,
    batch_id VARCHAR NOT NULL,
    updated_at TIMESTAMP(6) WITH TIME ZONE NOT NULL
)
WITH (
    format = 'PARQUET',
    sorted_by = ARRAY['customer_bk']
);

CREATE TABLE IF NOT EXISTS iceberg.dwh_detailed.stg_inn (
    id BIGINT NOT NULL,
    inn_bk VARCHAR NOT NULL,
    inn_name VARCHAR NOT NULL,
    is_deleted BOOLEAN NOT NULL,
    batch_id VARCHAR NOT NULL,
    updated_at TIMESTAMP(6) WITH TIME ZONE NOT NULL
)
WITH (
    format = 'PARQUET',
    sorted_by = ARRAY['id']
);

CREATE TABLE IF NOT EXISTS iceberg.dwh_detailed.stg_sku_inn (
    sku_id BIGINT NOT NULL,
    inn_id BIGINT NOT NULL,
    is_deleted BOOLEAN NOT NULL,
    batch_id VARCHAR NOT NULL,
    updated_at TIMESTAMP(6) WITH TIME ZONE NOT NULL
)
WITH (
    format = 'PARQUET',
    sorted_by = ARRAY['sku_id', 'inn_id']
);

CREATE TABLE IF NOT EXISTS iceberg.dwh_detailed.stg_sku_raw (
    id BIGINT NOT NULL,
    sku VARCHAR NOT NULL,
    sku_name VARCHAR NOT NULL,
    manufacturer_name VARCHAR NOT NULL,
    drug_form VARCHAR,
    category VARCHAR NOT NULL,
    is_rx BOOLEAN NOT NULL,
    is_vital BOOLEAN NOT NULL,
    pack_qty DECIMAL(10, 2) NOT NULL,
    is_active BOOLEAN NOT NULL,
    is_deleted BOOLEAN NOT NULL,
    batch_id VARCHAR NOT NULL,
    updated_at TIMESTAMP(6) WITH TIME ZONE NOT NULL
)
WITH (
    format = 'PARQUET',
    sorted_by = ARRAY['sku']
);

-- =============================================================================
-- 5. Служебные таблицы управления батчами и watermark
-- =============================================================================

CREATE TABLE IF NOT EXISTS iceberg.dwh_detailed.meta_load_batches (
    batch_id VARCHAR NOT NULL,
    offsets_json VARCHAR NOT NULL,
    status VARCHAR NOT NULL,
    events_count BIGINT NOT NULL,
    started_at TIMESTAMP(6) WITH TIME ZONE NOT NULL,
    finished_at TIMESTAMP(6) WITH TIME ZONE,
    is_replay BOOLEAN NOT NULL,
    last_replay_at TIMESTAMP(6) WITH TIME ZONE
)
WITH (
    format = 'PARQUET'
);

CREATE TABLE IF NOT EXISTS iceberg.dwh_detailed.meta_watermarks (
    topic VARCHAR NOT NULL,
    partition_id INTEGER NOT NULL,
    next_offset BIGINT NOT NULL,
    updated_at TIMESTAMP(6) WITH TIME ZONE NOT NULL
)
WITH (
    format = 'PARQUET'
);
