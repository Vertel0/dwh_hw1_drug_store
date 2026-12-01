-- Миграция складского сервиса: wms_service_db

CREATE TABLE IF NOT EXISTS supplier (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    supplier_bk TEXT NOT NULL UNIQUE,
    supplier_name TEXT NOT NULL,
    country TEXT NOT NULL,
    is_active BOOLEAN NOT NULL DEFAULT true,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS distribution_center (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    dc_bk TEXT NOT NULL UNIQUE,
    dc_name TEXT NOT NULL,
    region TEXT NOT NULL,
    city TEXT NOT NULL,
    is_active BOOLEAN NOT NULL DEFAULT true,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS batch (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    batch_bk TEXT NOT NULL UNIQUE,
    sku TEXT NOT NULL,
    series_no TEXT NOT NULL,
    manufactured_date DATE NOT NULL,
    expiry_date DATE NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (sku, series_no),
    CONSTRAINT batch_expiry_check CHECK (expiry_date > manufactured_date)
);

CREATE TABLE IF NOT EXISTS purchase_line (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    purchase_bk TEXT NOT NULL,
    line_no INT NOT NULL,
    supplier_id BIGINT NOT NULL REFERENCES supplier(id),
    supplier_bk TEXT NOT NULL,
    dc_id BIGINT NOT NULL REFERENCES distribution_center(id),
    dc_bk TEXT NOT NULL,
    sku TEXT NOT NULL,
    batch_id BIGINT REFERENCES batch(id),
    batch_bk TEXT,
    ordered_at TIMESTAMPTZ NOT NULL,
    received_at TIMESTAMPTZ,
    quantity NUMERIC(12, 3) NOT NULL CHECK (quantity > 0),
    unit_cost NUMERIC(14, 2) NOT NULL CHECK (unit_cost >= 0),
    line_cost NUMERIC(14, 2) NOT NULL CHECK (line_cost >= 0),
    currency CHAR(3) NOT NULL DEFAULT 'RUB',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (purchase_bk, line_no)
);

CREATE TABLE IF NOT EXISTS movement (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    movement_bk TEXT NOT NULL UNIQUE,
    batch_id BIGINT NOT NULL REFERENCES batch(id),
    batch_bk TEXT NOT NULL,
    sku TEXT NOT NULL,
    movement_type TEXT NOT NULL CHECK (movement_type IN ('receipt', 'transfer', 'sale_writeoff', 'return', 'writeoff')),
    src_type TEXT CHECK (src_type IN ('dc', 'pharmacy', 'supplier')),
    src_bk TEXT,
    dst_type TEXT CHECK (dst_type IN ('dc', 'pharmacy', 'customer')),
    dst_bk TEXT,
    qty NUMERIC(12, 3) NOT NULL CHECK (qty > 0),
    dispatched_at TIMESTAMPTZ,
    moved_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT movement_time_check CHECK (dispatched_at IS NULL OR moved_at >= dispatched_at)
);

CREATE TABLE IF NOT EXISTS stock_balance (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    location_type TEXT NOT NULL CHECK (location_type IN ('dc', 'pharmacy')),
    location_bk TEXT NOT NULL,
    sku TEXT NOT NULL,
    batch_id BIGINT NOT NULL REFERENCES batch(id),
    batch_bk TEXT NOT NULL,
    qty_on_hand NUMERIC(12, 3) NOT NULL CHECK (qty_on_hand >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (location_type, location_bk, batch_bk)
);

-- Схема contract
CREATE SCHEMA IF NOT EXISTS contract;

CREATE OR REPLACE VIEW contract.v_supplier AS
SELECT
    supplier_bk,
    supplier_name,
    country,
    is_active,
    updated_at
FROM supplier;

CREATE OR REPLACE VIEW contract.v_distribution_center AS
SELECT
    dc_bk,
    dc_name,
    region,
    city,
    is_active,
    updated_at
FROM distribution_center;

CREATE OR REPLACE VIEW contract.v_batch AS
SELECT
    batch_bk,
    sku,
    series_no,
    manufactured_date,
    expiry_date,
    received_at,
    updated_at
FROM batch;

CREATE OR REPLACE VIEW contract.v_purchase_line AS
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
    currency,
    updated_at
FROM purchase_line;

CREATE OR REPLACE VIEW contract.v_movement AS
SELECT
    movement_bk,
    batch_bk,
    sku,
    movement_type,
    src_type,
    src_bk,
    dst_type,
    dst_bk,
    qty,
    dispatched_at,
    moved_at,
    updated_at
FROM movement;

CREATE OR REPLACE VIEW contract.v_stock AS
SELECT
    location_type,
    location_bk,
    sku,
    batch_bk,
    qty_on_hand,
    updated_at
FROM stock_balance;
