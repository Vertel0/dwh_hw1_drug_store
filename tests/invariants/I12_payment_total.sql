INSERT INTO pharmacy (pharmacy_bk, pharmacy_name, region, city, address, opened_at)
VALUES ('PH-TEST-I12', 'Test Pharmacy I12', 'RU-MOW', 'Moscow', 'Street 1', '2026-01-01');

INSERT INTO cash_register (pharmacy_id, pharmacy_bk, register_bk)
VALUES ((SELECT id FROM pharmacy WHERE pharmacy_bk = 'PH-TEST-I12'), 'PH-TEST-I12', 'CR-TEST-I12');

INSERT INTO shift (cash_register_id, shift_bk, cashier_bk)
VALUES ((SELECT id FROM cash_register WHERE register_bk = 'CR-TEST-I12'), 'SHIFT-TEST-I12', 'CASHIER-1');

INSERT INTO receipt (receipt_bk, pharmacy_id, pharmacy_bk, shift_id, shift_bk, cashier_bk, doc_type, total_amount)
VALUES ('RCPT-TEST-I12', (SELECT id FROM pharmacy WHERE pharmacy_bk = 'PH-TEST-I12'), 'PH-TEST-I12', (SELECT id FROM shift WHERE shift_bk = 'SHIFT-TEST-I12'), 'SHIFT-TEST-I12', 'CASHIER-1', 'sale', 100.00);

INSERT INTO receipt_line (receipt_id, receipt_bk, line_no, sku, batch_bk, quantity, unit_price, line_discount, line_amount, sku_name_snapshot)
VALUES ((SELECT id FROM receipt WHERE receipt_bk = 'RCPT-TEST-I12'), 'RCPT-TEST-I12', 1, 'SKU-1', 'BATCH-1', 1.0, 100.00, 0.00, 100.00, 'Test');

-- Оплата 50.00 вместо требуемых 100.00 -> P0001
INSERT INTO payment (receipt_id, receipt_bk, payment_no, payment_method, amount)
VALUES ((SELECT id FROM receipt WHERE receipt_bk = 'RCPT-TEST-I12'), 'RCPT-TEST-I12', 1, 'cash', 50.00);
