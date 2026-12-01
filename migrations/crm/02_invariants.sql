-- Инварианты для сервиса CRM: crm_service_db

-- P2: При soft delete персональные данные автоматически обезличиваются
CREATE OR REPLACE FUNCTION trg_anonymize_customer_on_delete() RETURNS trigger AS $$
BEGIN
    IF NEW.is_deleted = true AND (OLD.is_deleted = false OR OLD.is_deleted IS NULL) THEN
        NEW.full_name := 'ANONYMIZED';
        NEW.phone := NULL;
        NEW.email := NULL;
        NEW.anonymized_at := clock_timestamp();
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_customer_soft_delete ON customer;
CREATE TRIGGER trg_customer_soft_delete
BEFORE UPDATE OF is_deleted ON customer
FOR EACH ROW EXECUTE FUNCTION trg_anonymize_customer_on_delete();

-- Автоматическое обновление updated_at на всех таблицах CRM
CREATE OR REPLACE FUNCTION trg_set_updated_at() RETURNS trigger AS $$
BEGIN
    NEW.updated_at := clock_timestamp();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_customer_updated_at ON customer;
CREATE TRIGGER trg_customer_updated_at
BEFORE UPDATE ON customer
FOR EACH ROW EXECUTE FUNCTION trg_set_updated_at();

DROP TRIGGER IF EXISTS trg_loyalty_card_updated_at ON loyalty_card;
CREATE TRIGGER trg_loyalty_card_updated_at
BEFORE UPDATE ON loyalty_card
FOR EACH ROW EXECUTE FUNCTION trg_set_updated_at();

DROP TRIGGER IF EXISTS trg_consent_updated_at ON consent;
CREATE TRIGGER trg_consent_updated_at
BEFORE UPDATE ON consent
FOR EACH ROW EXECUTE FUNCTION trg_set_updated_at();
