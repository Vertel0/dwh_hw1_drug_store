INSERT INTO sku (sku, sku_name, manufacturer_name, category)
VALUES ('SKU-TEST-I6', 'Test Drug I6', 'Test Pharma', 'otc');

INSERT INTO price (sku_id, sku, price_scope, scope_bk, price, currency, valid_from, valid_to, is_current)
VALUES ((SELECT id FROM sku WHERE sku = 'SKU-TEST-I6'), 'SKU-TEST-I6', 'chain', 'ALL', 100.00, 'RUB', '2025-01-01 00:00:00+00', '2025-06-01 00:00:00+00', true);

INSERT INTO price (sku_id, sku, price_scope, scope_bk, price, currency, valid_from, valid_to, is_current)
VALUES ((SELECT id FROM sku WHERE sku = 'SKU-TEST-I6'), 'SKU-TEST-I6', 'chain', 'ALL', 120.00, 'RUB', '2025-06-01 00:00:00+00', '2025-12-01 00:00:00+00', true);
