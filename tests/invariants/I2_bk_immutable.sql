INSERT INTO sku (sku, sku_name, manufacturer_name, category)
VALUES ('SKU-TEST-I2', 'Test Drug I2', 'Test Pharma', 'otc');

UPDATE sku SET sku = 'SKU-TEST-CHANGED' WHERE sku = 'SKU-TEST-I2';
