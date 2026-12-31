-- 10_streaming_tables.sql - Tables Iceberg écrites par le job de streaming (Gorgui).
-- Catalogue Iceberg : « lake » (infra/spark).
-- Les namespaces bronze / silver / gold sont créés par le script de Mouslimatou (sql/00_*).
-- Exécution : spark-sql -f sql/10_streaming_tables.sql  

CREATE NAMESPACE IF NOT EXISTS lake.g2_bronze;
CREATE NAMESPACE IF NOT EXISTS lake.g2_silver;
CREATE NAMESPACE IF NOT EXISTS lake.g2_gold;

-- Bronze : le message Kafka tel quel (clé, valeur JSON, partition, offset, horodatage).
CREATE TABLE IF NOT EXISTS lake.g2_bronze.trip_events_raw (
  cle               STRING,
  valeur            STRING,
  topic             STRING,
  partition         INT,
  offset            BIGINT,
  horodatage_kafka  TIMESTAMP
) USING iceberg
PARTITIONED BY (days(horodatage_kafka))
TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true',
               'write.metadata.previous-versions-max'='20');

-- Silver : événements valides (event_time = heure locale NYC, ingest_ts = UTC réel).
CREATE TABLE IF NOT EXISTS lake.g2_silver.trip_events (
  trip_id         STRING,
  event_type      STRING,
  event_time      TIMESTAMP,
  pu_location_id  INT,
  do_location_id  INT,
  duration_s      DOUBLE,
  distance_mi     DOUBLE,
  total_amount    DOUBLE,
  ingest_ts       TIMESTAMP,
  replay_loop     INT,
  kafka_partition INT,
  kafka_offset    BIGINT
) USING iceberg
PARTITIONED BY (days(event_time))
TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true',
               'write.metadata.previous-versions-max'='20');

-- Quarantaine du flux : message d'origine + motif du rejet.
CREATE TABLE IF NOT EXISTS lake.g2_silver.trip_events_quarantine (
  valeur           STRING,
  motif_rejet      STRING,
  kafka_partition  INT,
  kafka_offset     BIGINT,
  quarantine_ts    TIMESTAMP
) USING iceberg
PARTITIONED BY (days(quarantine_ts))
TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true',
               'write.metadata.previous-versions-max'='20');

-- Gold : indicateurs temps réel (clé logique : indicateur + zone_id + fin_fenetre).
-- zone_id est NULL pour l'indicateur 2 (réseau entier).
CREATE TABLE IF NOT EXISTS lake.g2_gold.indicateurs_temps_reel (
  indicateur        STRING,
  zone_id           INT,
  debut_fenetre     TIMESTAMP,
  fin_fenetre       TIMESTAMP,
  valeur            DOUBLE,
  valeur_reference  DOUBLE,
  ecart_pct         DOUBLE,
  nb_courses        BIGINT,
  ingest_ts_max     TIMESTAMP,
  maj_ts            TIMESTAMP
) USING iceberg
PARTITIONED BY (days(fin_fenetre))
TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true',
               'write.metadata.previous-versions-max'='20');

-- Entretien conseillé (petits fichiers créés par les micro-lots) :
--   CALL lake.system.rewrite_data_files(table => 'g2_bronze.trip_events_raw');
--   CALL lake.system.expire_snapshots(table => 'g2_gold.indicateurs_temps_reel', older_than => TIMESTAMP '...');
