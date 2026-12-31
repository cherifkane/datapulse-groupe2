-- SILVER : courses typées, dédoublonnées, nettoyées.
-- Partitionnement caché days(pickup_ts) : les requêtes filtrent par date de prise en
-- charge ; Iceberg élague les fichiers sans colonne « jour » à gérer, et l'évolution
-- de la granularité (mois, heure) reste possible sans réécrire les données.
-- Ordre de grandeur : ~3,3 M courses/mois -> ~110 000 lignes/jour, donc des fichiers
-- de taille raisonnable ; un partitionnement à l'heure produirait trop de petits fichiers.
-- g2_silver.trip_events (flux) est créée par Gorgui.
CREATE TABLE IF NOT EXISTS g2_silver.yellow_trips (
  trip_key              STRING,
  vendor_id             INT,
  pickup_ts             TIMESTAMP,
  dropoff_ts            TIMESTAMP,
  duration_s            BIGINT,
  passenger_count       INT,
  trip_distance_mi      DOUBLE,
  ratecode_id           INT,
  store_and_fwd_flag    STRING,
  pu_location_id        INT,
  do_location_id        INT,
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
  source_month          DATE,
  _source_file          STRING,
  _ingest_date          DATE
) USING iceberg
PARTITIONED BY (days(pickup_ts))
TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec'='zstd',
               'write.metadata.delete-after-commit.enabled'='true',
               'write.metadata.previous-versions-max'='20');

-- Courses rejetées : mêmes colonnes que silver + motif. Partition = mois du fichier
-- (la date de prise en charge peut elle-même être invalide ou absente).
CREATE TABLE IF NOT EXISTS g2_silver.trip_quarantine (
  trip_key              STRING,
  vendor_id             INT,
  pickup_ts             TIMESTAMP,
  dropoff_ts            TIMESTAMP,
  duration_s            BIGINT,
  passenger_count       INT,
  trip_distance_mi      DOUBLE,
  ratecode_id           INT,
  store_and_fwd_flag    STRING,
  pu_location_id        INT,
  do_location_id        INT,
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
  source_month          DATE,
  _source_file          STRING,
  _ingest_date          DATE,
  motif_rejet           STRING
) USING iceberg
PARTITIONED BY (source_month)
TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true',
               'write.metadata.previous-versions-max'='20', 'format-version'='2');

-- % de lignes conservées après chaque règle (données du graphique du rapport).
CREATE TABLE IF NOT EXISTS g2_silver.regles_rapport (
  ordre           INT,
  motif_rejet     STRING,
  rejetes         BIGINT,
  conserves_apres BIGINT,
  pct_conserve    DOUBLE,
  total_brut      BIGINT,
  source_month    DATE,
  calcule_le      TIMESTAMP
) USING iceberg
TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true',
               'write.metadata.previous-versions-max'='20', 'format-version'='2');
