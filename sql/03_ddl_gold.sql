-- GOLD : schéma en étoile (1 fait, 3 dimensions dont le temps) + références + indicateurs batch.
-- Les noms et colonnes de cette zone sont un CONTRAT avec Gorgui (ref_*) et Mouhamad (agg_*).
-- Jour de la semaine : ISO, 1 = lundi ... 7 = dimanche. Heures : heure locale de New York.

CREATE TABLE IF NOT EXISTS g2_gold.dim_temps (
  id_temps         INT,      -- AAAAMMJJHH
  date             DATE,
  annee            INT,
  mois             INT,
  jour             INT,
  heure            INT,
  jour_semaine     INT,
  nom_jour_semaine STRING,
  est_weekend      BOOLEAN,
  mois_debut       DATE
) USING iceberg TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true',
               'write.metadata.previous-versions-max'='20', 'format-version'='2');


CREATE TABLE IF NOT EXISTS g2_gold.dim_zone (
  id_zone        INT,
  arrondissement STRING,
  zone           STRING,
  zone_service   STRING
) USING iceberg TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true',
               'write.metadata.previous-versions-max'='20', 'format-version'='2');


CREATE TABLE IF NOT EXISTS g2_gold.dim_paiement (
  id_paiement INT,
  libelle     STRING
) USING iceberg TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true',
               'write.metadata.previous-versions-max'='20', 'format-version'='2');


-- Fait : une ligne par course conservée. Partition days(pickup_ts) (voir silver).
CREATE TABLE IF NOT EXISTS g2_gold.fait_course (
  trip_key        STRING,
  id_temps_depart INT,
  id_zone_depart  INT,
  id_zone_arrivee INT,
  id_paiement     INT,
  pickup_ts       TIMESTAMP,
  dropoff_ts      TIMESTAMP,
  duree_s         INT,
  distance_mi     DOUBLE,
  montant_total   DOUBLE,
  tarif_base      DOUBLE,
  pourboire       DOUBLE,
  vitesse_mph     DOUBLE,
  passagers       INT,
  source_month    DATE
) USING iceberg
PARTITIONED BY (days(pickup_ts))
TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec'='zstd',
               'write.metadata.delete-after-commit.enabled'='true',
               'write.metadata.previous-versions-max'='20');
-- NB : pourboire_pct n'existe volontairement pas ici ; elle est ajoutée par la
-- démonstration d'évolution de schéma (sql/iceberg_demos.sql).

-- Références lues par le streaming (jointure flux-statique), contrat avec Gorgui.
CREATE TABLE IF NOT EXISTS g2_gold.ref_historique_demande (
  zone_id            INT,
  jour_semaine       INT,
  heure              INT,
  moyenne_courses    DOUBLE,   -- moyenne par heure, jours sans course comptés à 0
  ecart_type_courses DOUBLE,
  total_courses      BIGINT,
  nb_jours           INT
) USING iceberg TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true',
               'write.metadata.previous-versions-max'='20', 'format-version'='2');


CREATE TABLE IF NOT EXISTS g2_gold.ref_duree_mediane_zone (
  zone_id         INT,
  duree_mediane_s DOUBLE,
  nb_courses      BIGINT
) USING iceberg TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true',
               'write.metadata.previous-versions-max'='20', 'format-version'='2');


-- Indicateurs batch 6, 7, 8 : colonnes alignées sur les clés Cassandra de Mouhamad.
CREATE TABLE IF NOT EXISTS g2_gold.agg_profil_demande (
  zone_id         INT,         -- 0 = ensemble du réseau
  jour_semaine    INT,
  heure           INT,
  moyenne_courses DOUBLE,
  total_courses   BIGINT,
  nb_jours        INT
) USING iceberg TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true',
               'write.metadata.previous-versions-max'='20', 'format-version'='2');


CREATE TABLE IF NOT EXISTS g2_gold.agg_top_zones_mois (
  mois           DATE,
  rang           INT,
  zone_id        INT,
  zone           STRING,
  arrondissement STRING,
  nb_courses     BIGINT
) USING iceberg TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true',
               'write.metadata.previous-versions-max'='20', 'format-version'='2');


CREATE TABLE IF NOT EXISTS g2_gold.agg_vitesse_zone_heure (
  zone_id             INT,
  heure               INT,
  vitesse_moyenne_mph DOUBLE,
  nb_courses          BIGINT
) USING iceberg TBLPROPERTIES ('write.metadata.delete-after-commit.enabled'='true',
               'write.metadata.previous-versions-max'='20', 'format-version'='2');

-- g2_gold.indicateurs_temps_reel (agrégats fenêtrés) est créée par Gorgui.
