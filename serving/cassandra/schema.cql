-- Modèle de restitution DataPulse (v1.1). Idempotent : relançable sans erreur.
CREATE KEYSPACE IF NOT EXISTS datapulse
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

USE datapulse;

-- ---------- Temps réel : valeurs courantes, 1 ligne par zone (upsert) ----------

-- Indicateurs 1 et 4 : courses des 60 dernières minutes (temps simulé) + écart à l'historique
CREATE TABLE IF NOT EXISTS demand_zone_current (
  zone_id        int PRIMARY KEY,
  window_end     timestamp,   -- fin de fenêtre, en temps simulé
  trips_60m      int,
  hist_ref       double,      -- référence historique interpolée entre deux heures (D12)
  deviation_pct  double,
  max_ingest_ts  timestamp,   -- temps réel : latence de bout en bout
  written_at     timestamp    -- temps réel : posé par Spark à l'écriture
);

-- Indicateurs 3 et 5 : durée moyenne sur 15 min + comparaison à la médiane historique
CREATE TABLE IF NOT EXISTS duration_zone_current (
  zone_id          int PRIMARY KEY,
  window_end       timestamp,
  trips_15m        int,
  avg_duration_min double,
  hist_median_min  double,
  deviation_pct    double,
  max_ingest_ts    timestamp,
  written_at       timestamp
);

-- ---------- Temps réel : série (indicateur 2) ----------

-- Une partition « nyc » reçoit une ligne par minute. Le TTL de 7 jours borne sa taille.
CREATE TABLE IF NOT EXISTS network_rate (
  scope          text,
  window_end     timestamp,
  trips_per_min  double,
  max_ingest_ts  timestamp,
  written_at     timestamp,
  PRIMARY KEY (scope, window_end)
) WITH CLUSTERING ORDER BY (window_end DESC)
  AND default_time_to_live = 604800;

-- ---------- Batch : indicateurs 6, 7 et 8 (rechargés chaque jour) ----------

CREATE TABLE IF NOT EXISTS demand_heatmap (
  dow        int,       -- jour de semaine, 1 = lundi
  hour       int,       -- 0 à 23
  avg_trips  double,
  loaded_at  timestamp,
  PRIMARY KEY (dow, hour)
);

CREATE TABLE IF NOT EXISTS top_zones_month (
  month      text,      -- 'AAAA-MM'
  rank       int,       -- 1 à 10
  zone_id    int,
  zone_name  text,
  trips      bigint,
  loaded_at  timestamp,
  PRIMARY KEY (month, rank)
);

CREATE TABLE IF NOT EXISTS speed_zone_hour (
  zone_id        int,
  hour           int,
  avg_speed_mph  double,
  loaded_at      timestamp,
  PRIMARY KEY (zone_id, hour)
);

-- ---------- Supervision (D9) : une ligne par job ----------

CREATE TABLE IF NOT EXISTS pipeline_heartbeat (
  job_name         text PRIMARY KEY,  -- 'streaming_indicators', 'load_batch'
  written_at       timestamp,
  last_window_end  timestamp,
  rows_written     bigint
);
