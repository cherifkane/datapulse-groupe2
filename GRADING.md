# GRADING – Groupe 2 – Thème T1 (NYC Yellow Taxi)

## Accès (identifiants : annexe confidentielle du rapport)
| Interface | URL | Compte | Rubriques |
|-----------|-----|--------|-----------|
| Tableau de bord Grafana | https://datapulse.exemple.org/grafana/ | correcteur (Viewer) | R6, R7, R9 |
| Airflow | https://datapulse.exemple.org/airflow/ | correcteur (Viewer) | R2, R8 |
| Kafka UI (Kafdrop, lecture seule) | https://datapulse.exemple.org/kafka/ | correcteur (auth de base) | R3 |
| Spark master UI | https://datapulse.exemple.org/spark/ | correcteur (auth de base) | R5 |
| API (bonus) | https://datapulse.exemple.org/api/health | public | Bonus |
| API indicateurs | https://datapulse.exemple.org/api/docs | correcteur (auth de base) | Bonus |

Vidéo de démonstration : <lien non répertorié>

## Dernière sortie de verify.sh (horodatée)
<copier ici la sortie de `./verify.sh`>

## Requêtes de vérification (résultat attendu)
Via le Thrift Server : `docker compose exec spark-thrift /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000 -f /sql/verify_queries.sql`

1. `SHOW TABLES IN gold;` -> fait_course, dim_temps, dim_zone, dim_paiement, ref_*, agg_*, indicateurs_temps_reel
2. `SELECT COUNT(*) FROM gold.fait_course;` -> ≈ 18 à 20 millions (valeur exacte : <à consigner>)
3. `SELECT * FROM gold.fait_course.snapshots;` -> >= 2 instantanés
4. `SELECT COUNT(*) FROM gold.fait_course VERSION AS OF <id>;` -> time travel (id pris à la requête 3)
5. Cassandra (données de moins de 5 min) :
   `docker compose exec cassandra cqlsh -e "SELECT job_name, written_at FROM datapulse.pipeline_heartbeat;"`
   -> `streaming_indicators` avec `written_at` datant de moins de 5 minutes

## Où trouver chaque exigence
| Exigence | Fichier(s) |
|----------|------------|
| Étape 1 – ingestion batch | airflow/dags/ingestion_tlc.py, ingestion/download_tlc.py, ingestion/load_to_hdfs.py |
| Étape 2 – ingestion temps réel | ingestion/producer.py, infra/kafka/create-topics.sh |
| Étape 3 – lakehouse Iceberg | sql/00_catalog.sql … 03_ddl_gold.sql, sql/iceberg_demos.sql |
| Étape 4 – batch | spark/batch/*.py, sql/queries.sql, mapreduce/ (RESULTATS.md) |
| Étape 5 – streaming | spark/streaming/*.py |
| Étape 6 – restitution | serving/cassandra/schema.cql, serving/load_batch.py |
| Étape 7 – orchestration | airflow/dags/datapulse_daily.py, airflow/dags/supervision_streaming.py |
| Étape 8 – visualisation | dashboard/build_dashboard.py, dashboard/datapulse.json, infra/grafana/ |
| Étape 9 – vérification | verify.sh, tests/, spark/quality/checks.py, .github/workflows/ci.yml |
| Déploiement et sécurité | docker-compose.yml, infra/proxy/Caddyfile, .env.example |
| API (bonus) | api/ |
