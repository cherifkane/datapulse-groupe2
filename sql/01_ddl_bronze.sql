-- BRONZE : données telles que reçues (seuls noms de colonnes et types sont unifiés).
-- Partitionnement : une partition par mois chargé (_ingest_date = 1er jour du mois,
-- décision D1). Recharger un mois remplace exactement une partition -> idempotent.
-- g2_bronze.trip_events_raw (flux Kafka) est créée par Gorgui.
CREATE TABLE IF NOT EXISTS g2_bronze.yellow_trips_raw (
  vendorid              INT,
  tpep_pickup_datetime  TIMESTAMP,
  tpep_dropoff_datetime TIMESTAMP,
  passenger_count       INT,
  trip_distance         DOUBLE,
  ratecodeid            INT,
  store_and_fwd_flag    STRING,
  pulocationid          INT,
  dolocationid          INT,
  payment_type          INT,
  fare_amount           DOUBLE,
  extra                 DOUBLE,
  mta_tax               DOUBLE,
  tip_amount            DOUBLE,
  tolls_amount          DOUBLE,
  improvement_surcharge DOUBLE,
  total_amount          DOUBLE,
  congestion_surcharge  DOUBLE,
  airport_fee           DOUBLE,
  cbd_congestion_fee    DOUBLE,
  _source_file          STRING,
  _ingest_date          DATE
) USING iceberg
PARTITIONED BY (_ingest_date)
TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec'='zstd',
               'write.metadata.delete-after-commit.enabled'='true',
               'write.metadata.previous-versions-max'='20');

CREATE TABLE IF NOT EXISTS g2_bronze.taxi_zones_raw (
  location_id  INT,
  borough      STRING,
  zone         STRING,
  service_zone STRING,
  _source_file STRING,
  _ingest_date DATE
) USING iceberg
TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true',
               'write.metadata.previous-versions-max'='20', 'format-version'='2');
