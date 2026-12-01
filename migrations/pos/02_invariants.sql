-- Инварианты для сервиса продаж: pos_service_db

ALTER TABLE receipt_line ADD COLUMN IF NOT EXISTS batch_expiry_date DATE;
ALTER TABLE receipt_line ADD COLUMN IF NOT EXISTS prescription_bk TEXT;

-- I10: Рецептурный препарат не отпускается без рецепта (23514 check violation)
ALTER TABLE receipt_line DROP CONSTRAINT IF EXISTS check_rx_prescription;
ALTER TABLE receipt_line ADD CONSTRAINT check_rx_prescription
CHECK (NOT is_rx_snapshot OR (prescription_bk IS NOT NULL AND prescription_bk <> ''));

-- I8: Нельзя продать партию с истекшим сроком годности (P0001)
CREATE OR REPLACE FUNCTION trg_check_sell_expired() RETURNS trigger AS $$
DECLARE
    v_receipt_dt TIMESTAMPTZ;
BEGIN
    SELECT receipt_dt INTO v_receipt_dt FROM receipt WHERE id = NEW.receipt_id;
    IF NEW.batch_expiry_date IS NOT NULL AND v_receipt_dt > NEW.batch_expiry_date THEN
        RAISE EXCEPTION 'Cannot sell expired batch (expiry: %, receipt_dt: %)', NEW.batch_expiry_date, v_receipt_dt
        USING ERRCODE = 'P0001';
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_receipt_line_check_expired ON receipt_line;
CREATE TRIGGER trg_receipt_line_check_expired
BEFORE INSERT OR UPDATE ON receipt_line
FOR EACH ROW EXECUTE FUNCTION trg_check_sell_expired();

-- I3: Сумма документа совпадает с суммой позиций (P0001, DEFERRABLE INITIALLY DEFERRED)
CREATE OR REPLACE FUNCTION check_receipt_total_matches_lines() RETURNS trigger AS $$
DECLARE
    v_receipt_id BIGINT;
    v_total_amount NUMERIC(14, 2);
    v_lines_total NUMERIC(14, 2);
BEGIN
    IF TG_TABLE_NAME = 'receipt' THEN
        v_receipt_id := NEW.id;
        v_total_amount := NEW.total_amount;
    ELSE
        v_receipt_id := NEW.receipt_id;
        SELECT total_amount INTO v_total_amount FROM receipt WHERE id = v_receipt_id;
    END IF;

    SELECT COALESCE(SUM(line_amount), 0) INTO v_lines_total
    FROM receipt_line WHERE receipt_id = v_receipt_id;

    IF v_lines_total <> v_total_amount THEN
        RAISE EXCEPTION 'Receipt total (%) does not match sum of lines (%)', v_total_amount, v_lines_total
        USING ERRCODE = 'P0001';
    END IF;

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_check_receipt_total_receipt ON receipt;
CREATE CONSTRAINT TRIGGER trg_check_receipt_total_receipt
AFTER INSERT OR UPDATE ON receipt
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW EXECUTE FUNCTION check_receipt_total_matches_lines();

DROP TRIGGER IF EXISTS trg_check_receipt_total_lines ON receipt_line;
CREATE CONSTRAINT TRIGGER trg_check_receipt_total_lines
AFTER INSERT OR UPDATE OR DELETE ON receipt_line
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW EXECUTE FUNCTION check_receipt_total_matches_lines();

-- I11: Возврат не превышает проданное (P0001)
CREATE OR REPLACE FUNCTION trg_check_refund_not_excess() RETURNS trigger AS $$
DECLARE
    v_parent_total NUMERIC(14, 2);
    v_prior_refunds NUMERIC(14, 2);
BEGIN
    IF NEW.doc_type = 'refund' THEN
        SELECT total_amount INTO v_parent_total
        FROM receipt WHERE receipt_bk = NEW.parent_receipt_bk;

        IF v_parent_total IS NULL THEN
            RAISE EXCEPTION 'Original receipt % not found for refund', NEW.parent_receipt_bk
            USING ERRCODE = 'P0001';
        END IF;

        SELECT COALESCE(SUM(total_amount), 0) INTO v_prior_refunds
        FROM receipt
        WHERE parent_receipt_bk = NEW.parent_receipt_bk
          AND id <> COALESCE(NEW.id, -1);

        IF (v_prior_refunds + NEW.total_amount) > v_parent_total THEN
            RAISE EXCEPTION 'Refund amount (%) exceeds original sale amount (%)'
            , (v_prior_refunds + NEW.total_amount), v_parent_total
            USING ERRCODE = 'P0001';
        END IF;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_receipt_refund_check ON receipt;
CREATE TRIGGER trg_receipt_refund_check
BEFORE INSERT OR UPDATE ON receipt
FOR EACH ROW EXECUTE FUNCTION trg_check_refund_not_excess();

-- I12: Сумма оплат совпадает с суммой документа (P0001, DEFERRABLE INITIALLY DEFERRED)
CREATE OR REPLACE FUNCTION check_payment_total_matches_receipt() RETURNS trigger AS $$
DECLARE
    v_receipt_id BIGINT;
    v_total_amount NUMERIC(14, 2);
    v_payments_total NUMERIC(14, 2);
BEGIN
    IF TG_TABLE_NAME = 'receipt' THEN
        v_receipt_id := NEW.id;
        v_total_amount := NEW.total_amount;
    ELSE
        v_receipt_id := NEW.receipt_id;
        SELECT total_amount INTO v_total_amount FROM receipt WHERE id = v_receipt_id;
    END IF;

    SELECT COALESCE(SUM(amount), 0) INTO v_payments_total
    FROM payment WHERE receipt_id = v_receipt_id;

    IF v_payments_total <> v_total_amount THEN
        RAISE EXCEPTION 'Payments sum (%) does not match receipt total (%)'
        , v_payments_total, v_total_amount
        USING ERRCODE = 'P0001';
    END IF;

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_check_payment_total_receipt ON receipt;
CREATE CONSTRAINT TRIGGER trg_check_payment_total_receipt
AFTER INSERT OR UPDATE ON receipt
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW EXECUTE FUNCTION check_payment_total_matches_receipt();

DROP TRIGGER IF EXISTS trg_check_payment_total_payment ON payment;
CREATE CONSTRAINT TRIGGER trg_check_payment_total_payment
AFTER INSERT OR UPDATE OR DELETE ON payment
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW EXECUTE FUNCTION check_payment_total_matches_receipt();

-- Автоматическое обновление updated_at на всех таблицах POS
CREATE OR REPLACE FUNCTION trg_set_updated_at() RETURNS trigger AS $$
BEGIN
    NEW.updated_at := clock_timestamp();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_pharmacy_updated_at ON pharmacy;
CREATE TRIGGER trg_pharmacy_updated_at
BEFORE UPDATE ON pharmacy
FOR EACH ROW EXECUTE FUNCTION trg_set_updated_at();

DROP TRIGGER IF EXISTS trg_cash_register_updated_at ON cash_register;
CREATE TRIGGER trg_cash_register_updated_at
BEFORE UPDATE ON cash_register
FOR EACH ROW EXECUTE FUNCTION trg_set_updated_at();

DROP TRIGGER IF EXISTS trg_shift_updated_at ON shift;
CREATE TRIGGER trg_shift_updated_at
BEFORE UPDATE ON shift
FOR EACH ROW EXECUTE FUNCTION trg_set_updated_at();

DROP TRIGGER IF EXISTS trg_receipt_updated_at ON receipt;
CREATE TRIGGER trg_receipt_updated_at
BEFORE UPDATE ON receipt
FOR EACH ROW EXECUTE FUNCTION trg_set_updated_at();

DROP TRIGGER IF EXISTS trg_receipt_line_updated_at ON receipt_line;
CREATE TRIGGER trg_receipt_line_updated_at
BEFORE UPDATE ON receipt_line
FOR EACH ROW EXECUTE FUNCTION trg_set_updated_at();

DROP TRIGGER IF EXISTS trg_payment_updated_at ON payment;
CREATE TRIGGER trg_payment_updated_at
BEFORE UPDATE ON payment
FOR EACH ROW EXECUTE FUNCTION trg_set_updated_at();
