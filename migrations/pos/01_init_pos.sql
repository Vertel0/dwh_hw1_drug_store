-- Миграция сервиса продаж: pos_service_db

CREATE TABLE IF NOT EXISTS pharmacy (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    pharmacy_bk TEXT NOT NULL UNIQUE,
    pharmacy_name TEXT NOT NULL,
    region TEXT NOT NULL,
    city TEXT NOT NULL,
    address TEXT NOT NULL,
    opened_at DATE NOT NULL,
    closed_at DATE,
    is_active BOOLEAN NOT NULL DEFAULT true,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS cash_register (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    pharmacy_id BIGINT NOT NULL REFERENCES pharmacy(id) ON DELETE CASCADE,
    pharmacy_bk TEXT NOT NULL,
    register_bk TEXT NOT NULL UNIQUE,
    serial_number TEXT,
    is_active BOOLEAN NOT NULL DEFAULT true,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS shift (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    cash_register_id BIGINT NOT NULL REFERENCES cash_register(id) ON DELETE CASCADE,
    shift_bk TEXT NOT NULL UNIQUE,
    cashier_bk TEXT NOT NULL,
    opened_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    closed_at TIMESTAMPTZ,
    status TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'closed')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS receipt (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    receipt_bk TEXT NOT NULL UNIQUE,
    pharmacy_id BIGINT NOT NULL REFERENCES pharmacy(id),
    pharmacy_bk TEXT NOT NULL,
    shift_id BIGINT NOT NULL REFERENCES shift(id),
    shift_bk TEXT NOT NULL,
    cashier_bk TEXT NOT NULL,
    customer_bk TEXT,
    receipt_dt TIMESTAMPTZ NOT NULL DEFAULT now(),
    doc_type TEXT NOT NULL CHECK (doc_type IN ('sale', 'refund')),
    parent_receipt_id BIGINT REFERENCES receipt(id),
    parent_receipt_bk TEXT,
    total_amount NUMERIC(14, 2) NOT NULL CHECK (total_amount >= 0),
    discount_amount NUMERIC(14, 2) NOT NULL DEFAULT 0.0 CHECK (discount_amount >= 0),
    currency CHAR(3) NOT NULL DEFAULT 'RUB',
    prescription_bk TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT refund_parent_required CHECK (doc_type = 'sale' OR (doc_type = 'refund' AND parent_receipt_bk IS NOT NULL))
);

CREATE TABLE IF NOT EXISTS receipt_line (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    receipt_id BIGINT NOT NULL REFERENCES receipt(id) ON DELETE CASCADE,
    receipt_bk TEXT NOT NULL,
    line_no INT NOT NULL,
    sku TEXT NOT NULL,
    batch_bk TEXT NOT NULL,
    quantity NUMERIC(12, 3) NOT NULL CHECK (quantity > 0),
    unit_price NUMERIC(14, 2) NOT NULL CHECK (unit_price >= 0),
    line_discount NUMERIC(14, 2) NOT NULL DEFAULT 0.0 CHECK (line_discount >= 0),
    line_amount NUMERIC(14, 2) NOT NULL CHECK (line_amount >= 0),
    is_rx_snapshot BOOLEAN NOT NULL DEFAULT false,
    sku_name_snapshot TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (receipt_bk, line_no),
    CONSTRAINT line_math_check CHECK (line_amount = (quantity * unit_price) - line_discount)
);

CREATE TABLE IF NOT EXISTS payment (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    receipt_id BIGINT NOT NULL REFERENCES receipt(id) ON DELETE CASCADE,
    receipt_bk TEXT NOT NULL,
    payment_no INT NOT NULL,
    payment_method TEXT NOT NULL CHECK (payment_method IN ('cash', 'card', 'bonus', 'certificate')),
    amount NUMERIC(14, 2) NOT NULL CHECK (amount > 0),
    currency CHAR(3) NOT NULL DEFAULT 'RUB',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (receipt_bk, payment_no)
);

CREATE INDEX IF NOT EXISTS idx_receipt_line_receipt_id ON receipt_line(receipt_id);
CREATE INDEX IF NOT EXISTS idx_payment_receipt_id ON payment(receipt_id);
CREATE INDEX IF NOT EXISTS idx_receipt_parent_bk ON receipt(parent_receipt_bk);

-- Схема contract
CREATE SCHEMA IF NOT EXISTS contract;

CREATE OR REPLACE VIEW contract.v_pharmacy AS
SELECT
    pharmacy_bk,
    pharmacy_name,
    region,
    city,
    address,
    opened_at,
    closed_at,
    is_active,
    updated_at
FROM pharmacy;

CREATE OR REPLACE VIEW contract.v_receipt AS
SELECT
    receipt_bk,
    pharmacy_bk,
    customer_bk,
    cashier_bk,
    shift_bk,
    receipt_dt,
    doc_type,
    parent_receipt_bk,
    total_amount,
    discount_amount,
    currency,
    prescription_bk,
    updated_at
FROM receipt;

CREATE OR REPLACE VIEW contract.v_receipt_line AS
SELECT
    receipt_bk,
    line_no,
    sku,
    batch_bk,
    quantity,
    unit_price,
    line_discount,
    line_amount,
    is_rx_snapshot,
    sku_name_snapshot,
    updated_at
FROM receipt_line;

CREATE OR REPLACE VIEW contract.v_payment AS
SELECT
    receipt_bk,
    payment_no,
    payment_method,
    amount,
    currency,
    updated_at
FROM payment;
