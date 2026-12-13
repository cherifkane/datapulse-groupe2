CREATE TABLE IF NOT EXISTS lake.bronze.smoke_test (id INT, note STRING) USING iceberg;
INSERT INTO lake.bronze.smoke_test VALUES (1, 'bonjour'), (2, 'datapulse');
SELECT * FROM lake.bronze.smoke_test;
SELECT snapshot_id, operation FROM lake.bronze.smoke_test.snapshots;
DROP TABLE lake.bronze.smoke_test;
