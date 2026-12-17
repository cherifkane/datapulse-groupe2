#!/usr/bin/env python3
"""
indicators.py - Job Spark Structured Streaming de DataPulse (point d'entrée de spark-submit).

    Kafka (topic trips) -> bronze (brut) + silver (nettoyé) + indicateurs 1 à 5
                        -> gold.indicateurs_temps_reel (Iceberg) + Cassandra

Lancement : voir spark/streaming/submit_streaming.sh (ou le service ``streaming`` du compose).
Toute la configuration est dans contract.py / variables d'environnement.

Le job tourne en permanence. S'il s'arrête (erreur, redémarrage du conteneur), il reprend
au checkpoint HDFS : aucune perte, et les écritures idempotentes évitent les doublons.
"""
from __future__ import annotations

import logging
import sys

from pyspark.sql import SparkSession

import contract as C
import pipeline as P
import sinks
from progress_log import ProgressLogger
from reference import ReferenceCache


def build_spark() -> SparkSession:
    return (SparkSession.builder.appName("datapulse-streaming")
            # Les horodatages TLC sont en heure locale de New York : on ne convertit JAMAIS.
            # Avec le fuseau de session UTC, event_time garde exactement l'heure affichée par la TLC.
            .config("spark.sql.session.timeZone", "UTC")
            # 200 partitions de shuffle (défaut) = 200 petits états par requête : inutile ici.
            # ATTENTION : cette valeur est figée dans le checkpoint au premier lancement.
            .config("spark.sql.shuffle.partitions", str(C.SHUFFLE_PARTITIONS))
            .config("spark.sql.streaming.stopGracefullyOnShutdown", "true")
            .config("spark.sql.streaming.metricsEnabled", "true")
            .config("spark.cassandra.connection.host", C.CASSANDRA_HOST)
            .config("spark.cassandra.output.ignoreNulls", "false")  # un écart devenu NULL doit effacer l'ancien (sinon valeur périmée)
            .getOrCreate())


def main() -> int:
    logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    log = logging.getLogger("streaming")
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    log.info("démarrage : topic=%s catalogue=%s trigger=%ss cassandra=%s",
             C.KAFKA_TOPIC, C.CATALOG, C.TRIGGER_SECONDS, C.CASSANDRA_ENABLED)

    spark.streams.addListener(ProgressLogger())
    raw = P.read_kafka(spark)
    rt = {"processingTime": f"{C.TRIGGER_SECONDS} seconds"}
    store = {"processingTime": f"{C.STORAGE_TRIGGER_SECONDS} seconds"}
    ref = ReferenceCache()

    P.start_bronze(raw, C.CHECKPOINT_BASE, store)
    P.start_silver(raw, C.CHECKPOINT_BASE, store)
    P.start_indicators(raw, ref, sinks.write_indicators, C.CHECKPOINT_BASE, rt)

    # Bloque tant qu'aucune requête n'échoue ; en cas d'échec l'exception sort -> code != 0
    # -> « restart: unless-stopped » relance le conteneur, qui reprend au checkpoint.
    spark.streams.awaitAnyTermination()
    return 0


if __name__ == "__main__":
    sys.exit(main())
