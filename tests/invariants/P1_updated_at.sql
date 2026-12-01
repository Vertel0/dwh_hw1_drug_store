INSERT INTO sku (sku, sku_name, manufacturer_name, category)
VALUES ('SKU-TEST-P1', 'Test Drug P1', 'Test Pharma', 'otc');

SELECT pg_sleep(0.02);

UPDATE sku SET sku_name = 'Test Drug P1 (Updated)' WHERE sku = 'SKU-TEST-P1';

SELECT (updated_at > created_at) AS ok
FROM sku
WHERE sku = 'SKU-TEST-P1';
