-- Миграция сервиса каталога: catalog_service_db

CREATE EXTENSION IF NOT EXISTS btree_gist;

CREATE TABLE IF NOT EXISTS inn (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    inn_bk TEXT NOT NULL UNIQUE,
    inn_name TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS sku (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    sku TEXT NOT NULL UNIQUE,
    sku_name TEXT NOT NULL,
    manufacturer_name TEXT NOT NULL,
    drug_form TEXT,
    category TEXT NOT NULL CHECK (category IN ('rx', 'otc', 'supplement', 'device', 'cosmetics')),
    is_rx BOOLEAN NOT NULL DEFAULT false,
    is_vital BOOLEAN NOT NULL DEFAULT false,
    pack_qty NUMERIC(10, 2) NOT NULL DEFAULT 1.0,
    is_active BOOLEAN NOT NULL DEFAULT true,
    is_deleted BOOLEAN NOT NULL DEFAULT false,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS sku_inn (
    sku_id BIGINT NOT NULL REFERENCES sku(id) ON DELETE CASCADE,
    inn_id BIGINT NOT NULL REFERENCES inn(id) ON DELETE CASCADE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (sku_id, inn_id)
);

CREATE TABLE IF NOT EXISTS price (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    sku_id BIGINT NOT NULL REFERENCES sku(id) ON DELETE CASCADE,
    sku TEXT NOT NULL,
    price_scope TEXT NOT NULL CHECK (price_scope IN ('chain', 'region', 'pharmacy')),
    scope_bk TEXT NOT NULL,
    price NUMERIC(14, 2) NOT NULL CHECK (price >= 0),
    currency CHAR(3) NOT NULL DEFAULT 'RUB',
    valid_from TIMESTAMPTZ NOT NULL,
    valid_to TIMESTAMPTZ,
    is_current BOOLEAN NOT NULL DEFAULT true,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT price_interval_valid CHECK (valid_to IS NULL OR valid_to > valid_from),
    CONSTRAINT price_no_overlap EXCLUDE USING gist (
        sku WITH =,
        price_scope WITH =,
        scope_bk WITH =,
        tstzrange(valid_from, valid_to, '[)') WITH &&
    )
);

CREATE TABLE IF NOT EXISTS sku_history (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    sku_id BIGINT NOT NULL REFERENCES sku(id) ON DELETE CASCADE,
    sku TEXT NOT NULL,
    sku_name TEXT NOT NULL,
    category TEXT NOT NULL,
    is_rx BOOLEAN NOT NULL,
    valid_from TIMESTAMPTZ NOT NULL,
    valid_to TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Схема contract
CREATE SCHEMA IF NOT EXISTS contract;

CREATE OR REPLACE VIEW contract.v_sku AS
SELECT
    s.sku,
    s.sku_name,
    (SELECT i.inn_name FROM sku_inn si JOIN inn i ON i.id = si.inn_id WHERE si.sku_id = s.id LIMIT 1) AS inn_name,
    s.manufacturer_name,
    s.drug_form,
    s.category,
    s.is_rx,
    s.is_vital,
    s.pack_qty,
    s.is_active,
    s.updated_at
FROM sku s
WHERE s.is_deleted = false;

CREATE OR REPLACE VIEW contract.v_price AS
SELECT
    sku,
    price_scope,
    scope_bk,
    price,
    currency,
    valid_from,
    valid_to,
    (valid_to IS NULL) AS is_current,
    updated_at
FROM price;
