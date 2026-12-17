#!/usr/bin/env bash
# Lance le job de streaming sur le cluster Spark standalone (service « streaming » du compose).
# L'image datapulse/spark (infra/spark) embarque déjà Iceberg 1.6.1 et le driver Postgres, et son
# ENTRYPOINT génère spark-defaults.conf (catalogue « lake », HDFS). Il manque deux connecteurs,
# récupérés au démarrage via --packages (le conteneur a donc besoin d'Internet au 1er lancement,
# puis du cache /tmp/.ivy2) : source Kafka et Cassandra. Versions : à garder alignées sur infra/VERSIONS.md.
set -euo pipefail
SPARK_MASTER="${SPARK_MASTER:-spark://spark-master:7077}"
PACKAGES="${SPARK_PACKAGES:-org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1}"
cd "$(dirname "$0")"
# Mode client : le driver tourne dans CE conteneur, les exécuteurs (sur le worker) doivent pouvoir le
# joindre -> nom du service (spark.driver.host) et écoute sur toutes les interfaces.
# Le streaming ne prend que 1 cœur pour laisser le batch (Airflow) travailler.
exec /opt/spark/bin/spark-submit \
  --master "$SPARK_MASTER" \
  --name datapulse-streaming \
  --packages "$PACKAGES" \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --conf spark.driver.host="${STREAMING_DRIVER_HOST:-streaming}" \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.cores.max="${STREAMING_CORES:-1}" \
  --conf spark.executor.cores=1 \
  --conf spark.executor.memory="${STREAMING_EXECUTOR_MEMORY:-768m}" \
  --conf spark.driver.memory="${STREAMING_DRIVER_MEMORY:-768m}" \
  indicators.py
