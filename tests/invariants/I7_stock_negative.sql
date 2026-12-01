INSERT INTO supplier (supplier_bk, supplier_name, country)
VALUES ('SUP-TEST-I7', 'Test Supplier', 'RU');

INSERT INTO distribution_center (dc_bk, dc_name, region, city)
VALUES ('DC-TEST-I7', 'Test DC', 'RU-MOW', 'Moscow');

INSERT INTO batch (batch_bk, sku, series_no, manufactured_date, expiry_date)
VALUES ('BATCH-TEST-I7', 'SKU-TEST-I7', 'SERIES-I7', '2025-01-01', '2027-01-01');

INSERT INTO stock_balance (location_type, location_bk, sku, batch_id, batch_bk, qty_on_hand)
VALUES ('dc', 'DC-TEST-I7', 'SKU-TEST-I7', (SELECT id FROM batch WHERE batch_bk = 'BATCH-TEST-I7'), 'BATCH-TEST-I7', -10.0);
