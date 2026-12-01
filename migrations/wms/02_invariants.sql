-- Инварианты для складского сервиса: wms_service_db

-- I9: Нельзя принять на склад партию с истекшим сроком годности (P0001)
CREATE OR REPLACE FUNCTION trg_check_batch_receive_not_expired() RETURNS trigger AS $$
BEGIN
    IF NEW.received_at::date > NEW.expiry_date THEN
        RAISE EXCEPTION 'Cannot receive expired batch (expiry: %, received: %)', NEW.expiry_date, NEW.received_at
        USING ERRCODE = 'P0001';
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_batch_receive_expired ON batch;
CREATE TRIGGER trg_batch_receive_expired
BEFORE INSERT OR UPDATE ON batch
FOR EACH ROW EXECUTE FUNCTION trg_check_batch_receive_not_expired();

-- Автоматическое обновление updated_at на всех таблицах WMS
CREATE OR REPLACE FUNCTION trg_set_updated_at() RETURNS trigger AS $$
BEGIN
    NEW.updated_at := clock_timestamp();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_supplier_updated_at ON supplier;
CREATE TRIGGER trg_supplier_updated_at
BEFORE UPDATE ON supplier
FOR EACH ROW EXECUTE FUNCTION trg_set_updated_at();

DROP TRIGGER IF EXISTS trg_distribution_center_updated_at ON distribution_center;
CREATE TRIGGER trg_distribution_center_updated_at
BEFORE UPDATE ON distribution_center
FOR EACH ROW EXECUTE FUNCTION trg_set_updated_at();

DROP TRIGGER IF EXISTS trg_batch_updated_at ON batch;
CREATE TRIGGER trg_batch_updated_at
BEFORE UPDATE ON batch
FOR EACH ROW EXECUTE FUNCTION trg_set_updated_at();

DROP TRIGGER IF EXISTS trg_purchase_line_updated_at ON purchase_line;
CREATE TRIGGER trg_purchase_line_updated_at
BEFORE UPDATE ON purchase_line
FOR EACH ROW EXECUTE FUNCTION trg_set_updated_at();

DROP TRIGGER IF EXISTS trg_movement_updated_at ON movement;
CREATE TRIGGER trg_movement_updated_at
BEFORE UPDATE ON movement
FOR EACH ROW EXECUTE FUNCTION trg_set_updated_at();

DROP TRIGGER IF EXISTS trg_stock_balance_updated_at ON stock_balance;
CREATE TRIGGER trg_stock_balance_updated_at
BEFORE UPDATE ON stock_balance
FOR EACH ROW EXECUTE FUNCTION trg_set_updated_at();
