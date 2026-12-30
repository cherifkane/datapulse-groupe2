# GRADING – Groupe 2 – Thème T1 (Mobilité urbaine, NYC Yellow Taxi)

## Vidéo de démonstration
https://drive.google.com/file/d/1SpRTtOxAZHxwKbwUsJl7ajMftlbLOQmu/view?usp=drive_link

## Accès (identifiants : annexe confidentielle du rapport)
Accessible depuis le réseau de l’université.

| Interface | URL | Compte                             | Rubriques |
|---|---|------------------------------------|---|
| Grafana (organisation « Groupe 2 ») | https://10.158.31.80/grafana/ | g2e1                               | R6, R7, R9 |
| Airflow (DAG préfixés g2_) | https://10.158.31.80/airflow/ | g2                                 | R2, R8 |
| Kafka / Kafdrop (topic g2.events) | https://10.158.31.80/kafka/ | compte de la plateforme(etudiants) | R3 |
| Spark | https://10.158.31.80/spark/ | compte de la plateforme(etudiants) | R5, R6 |
| HDFS | https://10.158.31.80:9871/ | compte de la plateforme(etudiants) | R2, R4 |
| JupyterLab (verify.sh, SQL) | https://10.158.31.80/jupyter/ | g2e1                               | R4, R5, R11 |
| Journaux | https://10.158.31.80/logs/ | g2                                 | R10 |
| API (bonus) | https://10.158.31.80/g2/api/health et /g2/api/docs | –                                  | Bonus |

## Commandes de vérification
Depuis un terminal JupyterLab, à la racine du dépôt :

```bash
./verify.sh    # état de la plateforme, moins de 2 minutes
spark-submit spark/batch/run_sql.py --file sql/verify_queries.sql
pytest tests/  # tests unitaires
```

## Dernière sortie de verify.sh (horodatée)
```text
DataPulse g2 - 2026-12-30 20:34:50 UTC
== Kafka ==
OK     g2.events : 3 partitions
OK     offsets de fin : {0: 495403, 1: 575394, 2: 313482}
OK     dernier message : {"trip_id":"yellow_tripdata_2025-07-8591025771-0","event_type":"depose","event_time":"2025-07-12T17:55:06","pu_location_id":100,"do_location_id":236,"duration_s
== Cassandra ==
OK     dernière écriture du streaming il y a 21 s
OK     g2.demand_zone_current alimentée
OK     g2.duration_zone_current alimentée
OK     g2.network_rate alimentée
OK     g2.demand_heatmap alimentée
OK     g2.top_zones_month alimentée
OK     g2.speed_zone_hour alimentée
== Airflow ==
OK     g2_datapulse_daily : ['success', 'success', 'success', 'success', 'success']
OK     g2_supervision_streaming : ['success', 'success', 'success', 'success', 'success']
== Lakehouse ==
OK     lake.g2_bronze.yellow_trips_raw : 24083384 lignes
OK     lake.g2_bronze.trip_events_raw : 2627454 lignes
OK     lake.g2_silver.yellow_trips : 22293063 lignes
OK     lake.g2_silver.trip_events : 2572371 lignes
OK     lake.g2_gold.fait_course : 22293063 lignes
OK     lake.g2_gold.indicateurs_temps_reel : 1636898 lignes
Durée : 19 s - PLATEFORME OK
```

## Requêtes de vérification (résultats attendus)

| # | Requête | Résultat attendu |
|---|---|---|
| 1 | `SHOW TABLES IN lake.g2_gold;` | 10 tables : fait_course, dim_temps, dim_zone, dim_paiement, ref_*, agg_*, indicateurs_temps_reel |
| 2 | `SELECT COUNT(*) FROM lake.g2_gold.fait_course;` | 22 293 063 |
| 3 | `SELECT snapshot_id, committed_at, operation FROM lake.g2_gold.fait_course.snapshots ORDER BY committed_at;` | au moins 2 instantanés |
| 4 | `SELECT COUNT(*) FROM lake.g2_gold.fait_course VERSION AS OF <id le plus ancien de la requête 3>;` | time travel : nombre inférieur ou égal à celui de la requête 2 |
| 5 | `SELECT COUNT(*) FROM lake.g2_gold.fait_course f LEFT ANTI JOIN lake.g2_gold.dim_zone z ON z.id_zone = f.id_zone_depart;` | 0 clé orpheline |
| 6 | `SELECT motif_rejet, COUNT(*) FROM lake.g2_silver.trip_quarantine GROUP BY motif_rejet;` | 1 790 321 rejets au total (bronze = silver + quarantaine) |
| 7 | `SELECT COUNT(*) FROM lake.g2_gold.ref_historique_demande;` | au plus 44 184 (263 zones × 7 jours × 24 h) |
| 8 | CQL : `SELECT zone_id, window_end, trips_60m, hist_ref, deviation_pct, written_at FROM g2.demand_zone_current WHERE zone_id = 161;` | 1 ligne, written_at de moins de 5 minutes |

## API (bonus)
Routes : `/health`, `/indicators/demand-zones`, `/indicators/network-rate`, `/indicators/top-zones`.

## Où trouver chaque exigence

| Exigence | Fichiers |
|---|---|
| Étape 1 – Ingestion batch | airflow/dags/g2_datapulse_daily.py, ingestion/download_tlc.py, ingestion/load_to_hdfs.py |
| Étape 2 – Ingestion temps réel | ingestion/producer.py, spark/batch/prepare_replay.py |
| Étape 3 – Lakehouse | sql/, sql/iceberg_demos.sql |
| Étape 4 – Traitements batch | spark/batch/bronze_to_silver.py, spark/batch/silver_to_gold.py, sql/queries.sql |
| Étape 4 – MapReduce | mapreduce/, DAG g2_mapreduce (airflow/dags/g2_outils.py) |
| Étape 5 – Streaming | spark/streaming/ |
| Étape 6 – Restitution | serving/cassandra/schema.cql, serving/load_batch.py |
| Étape 7 – Orchestration | airflow/dags/ |
| Étape 8 – Visualisation | dashboard/ |
| Étape 9 – Vérification | verify.sh, tools/verify.py, spark/quality/checks.py, tests/ |
| API (bonus) | api/main.py |