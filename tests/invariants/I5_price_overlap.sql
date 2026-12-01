INSERT INTO sku (sku, sku_name, manufacturer_name, category)
VALUES ('SKU-TEST-I5', 'Test Drug I5', 'Test Pharma', 'otc');

INSERT INTO price (sku_id, sku, price_scope, scope_bk, price, currency, valid_from, valid_to, is_current)
VALUES ((SELECT id FROM sku WHERE sku = 'SKU-TEST-I5'), 'SKU-TEST-I5', 'chain', 'ALL', 150.00, 'RUB', '2026-01-01 00:00:00+00', '2026-06-01 00:00:00+00', false);

INSERT INTO price (sku_id, sku, price_scope, scope_bk, price, currency, valid_from, valid_to, is_current)
VALUES ((SELECT id FROM sku WHERE sku = 'SKU-TEST-I5'), 'SKU-TEST-I5', 'chain', 'ALL', 180.00, 'RUB', '2026-03-01 00:00:00+00', '2026-12-01 00:00:00+00', false);
