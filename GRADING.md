# GRADING – Groupe 2 – Thème T1 (NYC Yellow Taxi)

## Accès (identifiants : annexe confidentielle du rapport)
| Interface | URL |
|---|---|
| Grafana (organisation « Groupe 2 ») | https://10.158.31.80/grafana/ |
| Airflow (DAG préfixés g2_) | https://10.158.31.80/airflow/ |
| Kafka (topic g2.events) | https://10.158.31.80/kafka/ |
| Spark | https://10.158.31.80/spark/ |
| HDFS | https://10.158.31.80:9871/ |
| JupyterLab (verify.sh) | https://10.158.31.80/jupyter/ |
| Journaux | https://10.158.31.80/logs/ |
| API | https://10.158.31.80/g2/api/health et /g2/api/docs |

Vidéo de démonstration : <lien non répertorié>

## Dernière sortie de verify.sh (horodatée)
<coller la sortie de `./verify.sh`>

## Requêtes de vérification
`spark-submit spark/batch/run_sql.py --file sql/verify_queries.sql`
Nombre de lignes de lake.g2_gold.fait_course : <à consigner>

## Où trouver chaque exigence
| Exigence | Fichiers |
|---|---|
| Ingestion batch | airflow/dags/g2_datapulse_daily.py |
| Ingestion temps réel | ingestion/producer.py, spark/batch/prepare_replay.py |
| Lakehouse | sql/, spark/batch/ |
| MapReduce | mapreduce/, DAG g2_mapreduce |
| Streaming | spark/streaming/main.py |
| Restitution | serving/cassandra/schema.cql, serving/load_batch.py |
| Orchestration | airflow/dags/ |
| Visualisation | dashboard/datapulse.json |
| Vérification | verify.sh, tools/verify.py, tests/ |
| API (bonus) | api/main.py |
