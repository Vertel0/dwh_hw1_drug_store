-- Инварианты для сервиса каталога: catalog_service_db

-- I2: Неизменяемость business key (sku)
CREATE OR REPLACE FUNCTION trg_prevent_sku_bk_change() RETURNS trigger AS $$
BEGIN
    IF OLD.sku IS DISTINCT FROM NEW.sku THEN
        RAISE EXCEPTION 'Business key (sku) is immutable' USING ERRCODE = 'P0001';
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_sku_bk_immutable ON sku;
CREATE TRIGGER trg_sku_bk_immutable
BEFORE UPDATE OF sku ON sku
FOR EACH ROW EXECUTE FUNCTION trg_prevent_sku_bk_change();

-- I6: Ровно одна текущая цена для комбинации (sku, price_scope, scope_bk)
CREATE UNIQUE INDEX IF NOT EXISTS uq_price_single_current
ON price (sku, price_scope, scope_bk)
WHERE is_current = true;

-- P1: Автоматическое обновление updated_at через clock_timestamp()
CREATE OR REPLACE FUNCTION trg_set_updated_at() RETURNS trigger AS $$
BEGIN
    NEW.updated_at := clock_timestamp();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_sku_updated_at ON sku;
CREATE TRIGGER trg_sku_updated_at
BEFORE UPDATE ON sku
FOR EACH ROW EXECUTE FUNCTION trg_set_updated_at();

DROP TRIGGER IF EXISTS trg_price_updated_at ON price;
CREATE TRIGGER trg_price_updated_at
BEFORE UPDATE ON price
FOR EACH ROW EXECUTE FUNCTION trg_set_updated_at();

DROP TRIGGER IF EXISTS trg_inn_updated_at ON inn;
CREATE TRIGGER trg_inn_updated_at
BEFORE UPDATE ON inn
FOR EACH ROW EXECUTE FUNCTION trg_set_updated_at();

DROP TRIGGER IF EXISTS trg_sku_inn_updated_at ON sku_inn;
CREATE TRIGGER trg_sku_inn_updated_at
BEFORE UPDATE ON sku_inn
FOR EACH ROW EXECUTE FUNCTION trg_set_updated_at();

DROP TRIGGER IF EXISTS trg_sku_history_updated_at ON sku_history;
CREATE TRIGGER trg_sku_history_updated_at
BEFORE UPDATE ON sku_history
FOR EACH ROW EXECUTE FUNCTION trg_set_updated_at();
