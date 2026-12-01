INSERT INTO pharmacy (pharmacy_bk, pharmacy_name, region, city, address, opened_at)
VALUES ('PH-TEST-I8', 'Test Pharmacy I8', 'RU-MOW', 'Moscow', 'Street 1', '2026-01-01');

INSERT INTO cash_register (pharmacy_id, pharmacy_bk, register_bk)
VALUES ((SELECT id FROM pharmacy WHERE pharmacy_bk = 'PH-TEST-I8'), 'PH-TEST-I8', 'CR-TEST-I8');

INSERT INTO shift (cash_register_id, shift_bk, cashier_bk)
VALUES ((SELECT id FROM cash_register WHERE register_bk = 'CR-TEST-I8'), 'SHIFT-TEST-I8', 'CASHIER-1');

INSERT INTO receipt (receipt_bk, pharmacy_id, pharmacy_bk, shift_id, shift_bk, cashier_bk, doc_type, total_amount, receipt_dt)
VALUES ('RCPT-TEST-I8', (SELECT id FROM pharmacy WHERE pharmacy_bk = 'PH-TEST-I8'), 'PH-TEST-I8', (SELECT id FROM shift WHERE shift_bk = 'SHIFT-TEST-I8'), 'SHIFT-TEST-I8', 'CASHIER-1', 'sale', 100.00, '2026-05-01 00:00:00+00');

INSERT INTO receipt_line (receipt_id, receipt_bk, line_no, sku, batch_bk, quantity, unit_price, line_discount, line_amount, sku_name_snapshot, batch_expiry_date)
VALUES ((SELECT id FROM receipt WHERE receipt_bk = 'RCPT-TEST-I8'), 'RCPT-TEST-I8', 1, 'SKU-1', 'BATCH-EXPIRED', 1.0, 100.00, 0.00, 100.00, 'Test', '2026-01-01');
