INSERT INTO customer (customer_bk, full_name, phone, email)
VALUES ('CUST-TEST-P2', 'Ivan Ivanov', '+79991112233', 'ivan@test.ru');

UPDATE customer SET is_deleted = true WHERE customer_bk = 'CUST-TEST-P2';

SELECT (
    NOT EXISTS (SELECT 1 FROM contract.v_customer WHERE customer_bk = 'CUST-TEST-P2')
    AND EXISTS (SELECT 1 FROM customer WHERE customer_bk = 'CUST-TEST-P2' AND is_deleted = true)
    AND (SELECT phone FROM customer WHERE customer_bk = 'CUST-TEST-P2') IS NULL
) AS ok;
