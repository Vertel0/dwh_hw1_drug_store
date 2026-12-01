INSERT INTO pharmacy (pharmacy_bk, pharmacy_name, region, city, address, opened_at)
VALUES ('PH-TEST-I10', 'Test Pharmacy I10', 'RU-MOW', 'Moscow', 'Street 1', '2026-01-01');

INSERT INTO cash_register (pharmacy_id, pharmacy_bk, register_bk)
VALUES ((SELECT id FROM pharmacy WHERE pharmacy_bk = 'PH-TEST-I10'), 'PH-TEST-I10', 'CR-TEST-I10');

INSERT INTO shift (cash_register_id, shift_bk, cashier_bk)
VALUES ((SELECT id FROM cash_register WHERE register_bk = 'CR-TEST-I10'), 'SHIFT-TEST-I10', 'CASHIER-1');

INSERT INTO receipt (receipt_bk, pharmacy_id, pharmacy_bk, shift_id, shift_bk, cashier_bk, doc_type, total_amount)
VALUES ('RCPT-TEST-I10', (SELECT id FROM pharmacy WHERE pharmacy_bk = 'PH-TEST-I10'), 'PH-TEST-I10', (SELECT id FROM shift WHERE shift_bk = 'SHIFT-TEST-I10'), 'SHIFT-TEST-I10', 'CASHIER-1', 'sale', 100.00);

-- Рецептурный препарат без рецепта (prescription_bk IS NULL) -> 23514
INSERT INTO receipt_line (receipt_id, receipt_bk, line_no, sku, batch_bk, quantity, unit_price, line_discount, line_amount, sku_name_snapshot, is_rx_snapshot, prescription_bk)
VALUES ((SELECT id FROM receipt WHERE receipt_bk = 'RCPT-TEST-I10'), 'RCPT-TEST-I10', 1, 'SKU-1', 'BATCH-1', 1.0, 100.00, 0.00, 100.00, 'Test', true, NULL);
