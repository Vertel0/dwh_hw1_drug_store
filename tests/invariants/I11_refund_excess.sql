INSERT INTO pharmacy (pharmacy_bk, pharmacy_name, region, city, address, opened_at)
VALUES ('PH-TEST-I11', 'Test Pharmacy I11', 'RU-MOW', 'Moscow', 'Street 1', '2026-01-01');

INSERT INTO cash_register (pharmacy_id, pharmacy_bk, register_bk)
VALUES ((SELECT id FROM pharmacy WHERE pharmacy_bk = 'PH-TEST-I11'), 'PH-TEST-I11', 'CR-TEST-I11');

INSERT INTO shift (cash_register_id, shift_bk, cashier_bk)
VALUES ((SELECT id FROM cash_register WHERE register_bk = 'CR-TEST-I11'), 'SHIFT-TEST-I11', 'CASHIER-1');

INSERT INTO receipt (receipt_bk, pharmacy_id, pharmacy_bk, shift_id, shift_bk, cashier_bk, doc_type, total_amount)
VALUES ('RCPT-ORIG-I11', (SELECT id FROM pharmacy WHERE pharmacy_bk = 'PH-TEST-I11'), 'PH-TEST-I11', (SELECT id FROM shift WHERE shift_bk = 'SHIFT-TEST-I11'), 'SHIFT-TEST-I11', 'CASHIER-1', 'sale', 100.00);

INSERT INTO receipt_line (receipt_id, receipt_bk, line_no, sku, batch_bk, quantity, unit_price, line_discount, line_amount, sku_name_snapshot)
VALUES ((SELECT id FROM receipt WHERE receipt_bk = 'RCPT-ORIG-I11'), 'RCPT-ORIG-I11', 1, 'SKU-1', 'BATCH-1', 1.0, 100.00, 0.00, 100.00, 'Test');

-- Попытка вернуть 250.00 руб при продаже на 100.00 руб -> P0001
INSERT INTO receipt (receipt_bk, pharmacy_id, pharmacy_bk, shift_id, shift_bk, cashier_bk, doc_type, parent_receipt_bk, total_amount)
VALUES ('RCPT-REF-I11', (SELECT id FROM pharmacy WHERE pharmacy_bk = 'PH-TEST-I11'), 'PH-TEST-I11', (SELECT id FROM shift WHERE shift_bk = 'SHIFT-TEST-I11'), 'SHIFT-TEST-I11', 'CASHIER-1', 'refund', 'RCPT-ORIG-I11', 250.00);
