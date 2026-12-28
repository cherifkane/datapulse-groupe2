CREATE TABLE IF NOT EXISTS lake.g2_bronze.smoke_test (id INT, note STRING) USING iceberg;
INSERT INTO lake.g2_bronze.smoke_test VALUES (1, 'bonjour'), (2, 'datapulse');
SELECT * FROM lake.g2_bronze.smoke_test;
SELECT snapshot_id, operation FROM lake.g2_bronze.smoke_test.snapshots;
DROP TABLE lake.g2_bronze.smoke_test;
