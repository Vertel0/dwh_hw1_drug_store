-- Миграция сервиса CRM: crm_service_db

CREATE TABLE IF NOT EXISTS customer (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_bk TEXT NOT NULL UNIQUE,
    full_name TEXT,
    phone TEXT,
    email TEXT,
    birth_year INT CHECK (birth_year > 1900 AND birth_year <= 2026),
    sex TEXT CHECK (sex IN ('M', 'F')),
    city TEXT,
    region TEXT,
    loyalty_level TEXT,
    is_deleted BOOLEAN NOT NULL DEFAULT false,
    anonymized_at TIMESTAMPTZ,
    registered_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS loyalty_card (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id BIGINT NOT NULL REFERENCES customer(id) ON DELETE CASCADE,
    card_bk TEXT NOT NULL UNIQUE,
    customer_bk TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('active', 'blocked', 'closed')),
    bonus_balance NUMERIC(14, 2) NOT NULL DEFAULT 0.0 CHECK (bonus_balance >= 0),
    issued_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    closed_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Строго одна активная карта у клиента
CREATE UNIQUE INDEX IF NOT EXISTS uq_customer_single_active_card
ON loyalty_card (customer_id)
WHERE status = 'active';

CREATE TABLE IF NOT EXISTS consent (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id BIGINT NOT NULL REFERENCES customer(id) ON DELETE CASCADE,
    customer_bk TEXT NOT NULL,
    consent_type TEXT NOT NULL CHECK (consent_type IN ('personal_data', 'marketing')),
    status TEXT NOT NULL CHECK (status IN ('granted', 'revoked')),
    granted_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    revoked_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Строго одно активное согласие данного типа
CREATE UNIQUE INDEX IF NOT EXISTS uq_customer_single_active_consent
ON consent (customer_id, consent_type)
WHERE status = 'granted';

-- Схема contract
CREATE SCHEMA IF NOT EXISTS contract;

CREATE OR REPLACE VIEW contract.v_customer AS
SELECT
    c.customer_bk,
    c.birth_year,
    c.sex,
    c.city,
    c.region,
    c.loyalty_level,
    EXISTS (
        SELECT 1 FROM consent con
        WHERE con.customer_id = c.id
          AND con.consent_type = 'marketing'
          AND con.status = 'granted'
    ) AS marketing_opt_in,
    c.registered_at,
    c.updated_at
FROM customer c
WHERE c.is_deleted = false;

CREATE OR REPLACE VIEW contract.v_loyalty_card AS
SELECT
    card_bk,
    customer_bk,
    issued_at,
    closed_at,
    status,
    bonus_balance,
    updated_at
FROM loyalty_card;
