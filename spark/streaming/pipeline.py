"""
pipeline.py - Assemble les requêtes de streaming (Spark Structured Streaming).

Cinq requêtes indépendantes lisent le même topic Kafka, chacune avec son checkpoint :

    bronze_archive  Kafka brut        -> g2_bronze.trip_events_raw        (puits Iceberg)
    silver_events   Kafka -> nettoyé  -> g2_silver.trip_events (+ quarantaine)
    ind1_ind4       fenêtre 60 min    -> indicateurs 1 et 4
    ind2            fenêtre 5 min     -> indicateur 2
    ind3_ind5       fenêtre 15 min    -> indicateurs 3 et 5

Pourquoi plusieurs requêtes : Spark n'autorise pas plusieurs agrégations sur un même flux,
et un échec du silver ne doit pas arrêter les indicateurs (checkpoints séparés).
Les puits sont injectés (``emit``) : en production ce sont gold + Cassandra, dans les tests
une simple liste Python.
"""
from __future__ import annotations

import logging
from typing import Callable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

import contract as C
import sinks
import stream_common as S
from reference import ReferenceCache

LOG = logging.getLogger("streaming.pipeline")
Emit = Callable[[DataFrame, int], None]


def read_kafka(spark: SparkSession) -> DataFrame:
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", C.KAFKA_BOOTSTRAP)
            .option("subscribe", C.KAFKA_TOPIC)
            .option("startingOffsets", C.STARTING_OFFSETS)        # 1er lancement ; ensuite le checkpoint décide
            .option("maxOffsetsPerTrigger", C.MAX_OFFSETS_PER_TRIGGER)   # borne la taille d'un lot (mémoire)
            .option("failOnDataLoss", "false")                    # rétention 24 h : un long arrêt ne doit pas bloquer la reprise
            .load())


# --------------------------------------------------------------------------- #
# Fonctions appelées à chaque micro-lot (foreachBatch)
# --------------------------------------------------------------------------- #
def ind1_batch(ref: ReferenceCache, emit: Emit):
    """Lot d'agrégats de l'indicateur 1 -> lignes des indicateurs 1 et 4."""
    def fn(batch: DataFrame, batch_id: int) -> None:
        spark = batch.sparkSession
        batch = batch.persist()
        try:
            ind1 = S.as_indicator_rows(batch, C.IND_1, "nb_courses")
            ind4 = S.as_indicator_rows(S.add_demand_reference(batch, ref.demande(spark)),
                                       C.IND_4, "nb_courses", reference=True)
            emit(ind1.unionByName(ind4), batch_id)
        finally:
            batch.unpersist()
    return fn


def ind2_batch(emit: Emit):
    def fn(batch: DataFrame, batch_id: int) -> None:
        emit(S.as_indicator_rows(batch, C.IND_2, "valeur", zone=False), batch_id)
    return fn


def ind3_batch(ref: ReferenceCache, emit: Emit):
    """Lot d'agrégats de l'indicateur 3 -> lignes des indicateurs 3 et 5 (>= 10 courses)."""
    def fn(batch: DataFrame, batch_id: int) -> None:
        spark = batch.sparkSession
        batch = batch.persist()
        try:
            ind3 = S.as_indicator_rows(batch, C.IND_3, "duree_moyenne_s")
            ind5 = S.as_indicator_rows(S.add_duration_reference(batch, ref.duree(spark)),
                                       C.IND_5, "duree_moyenne_s", reference=True)
            emit(ind3.unionByName(ind5), batch_id)
        finally:
            batch.unpersist()
    return fn


# --------------------------------------------------------------------------- #
# Démarrage des requêtes
# --------------------------------------------------------------------------- #
def start_indicators(raw: DataFrame, ref: ReferenceCache, emit: Emit, checkpoint_base: str,
                     trigger: dict, watermark: str = C.WATERMARK, only=None) -> list:
    """Démarre les requêtes des indicateurs 1 à 5 à partir du flux brut ``raw``."""
    events = S.watermarked_unique(S.valid_events(S.parse_events(raw)), watermark)

    def go(name: str, agg: DataFrame, fn):
        if only and name != only:
            return None
        return (agg.writeStream.queryName(name).outputMode("update")
                   .foreachBatch(fn).trigger(**trigger)
                   .option("checkpointLocation", f"{checkpoint_base}/{name}").start())

    requetes = [
        go("ind1_ind4", S.ind1_pickups_per_zone(events), ind1_batch(ref, emit)),
        go("ind2", S.ind2_network_per_minute(events), ind2_batch(emit)),
        go("ind3_ind5", S.ind3_duration_per_zone(events), ind3_batch(ref, emit)),
    ]
    return [q for q in requetes if q is not None]


def start_silver(raw: DataFrame, checkpoint_base: str, trigger: dict,
                 write: Callable[[DataFrame, int], None] = sinks.write_silver):
    """Événements nettoyés -> silver ; les rejets vont en quarantaine avec leur motif.

    Pas de watermark ici : un événement en retard n'est PAS perdu dans le silver (il ne sera
    simplement pas compté dans les fenêtres déjà closes). Le dédoublonnage se fait par MERGE.
    """
    def fn(batch: DataFrame, batch_id: int) -> None:
        write(S.with_motif_rejet(S.parse_events(batch)), batch_id)

    return (raw.writeStream.queryName("silver_events").foreachBatch(fn).trigger(**trigger)
               .option("checkpointLocation", f"{checkpoint_base}/silver_events").start())


def start_bronze(raw: DataFrame, checkpoint_base: str, trigger: dict, table: str = C.T_BRONZE_EVENTS):
    """Archive le message Kafka tel quel : clé, valeur JSON, partition, offset, horodatage."""
    bronze = raw.select(F.col("key").cast("string").alias("cle"), F.col("value").cast("string").alias("valeur"),
                        "topic", "partition", "offset", F.col("timestamp").alias("horodatage_kafka"))
    return (bronze.writeStream.queryName("bronze_archive").format("iceberg").outputMode("append")
                  .trigger(**trigger).option("checkpointLocation", f"{checkpoint_base}/bronze_archive")
                  .option("fanout-enabled", "true")          # un lot peut toucher 2 jours (partitions) sans tri préalable
                  .toTable(table))


def start_stockage(raw: DataFrame, checkpoint_base: str, trigger: dict):
    """Bronze ET silver dans une seule requête : un seul consommateur Kafka (limite de 896 Mo).

    Elle reprend le checkpoint « silver_events ». Seul le premier lot après un (re)démarrage peut
    être un rejeu : il passe par un MERGE, les suivants par un simple ajout.
    """
    premier = [True]

    def fn(batch: DataFrame, batch_id: int) -> None:
        with sinks._VERROU_GOLD:                 # une seule écriture Iceberg à la fois : pics plus bas
            batch = batch.persist()
            try:
                sinks.write_bronze(batch, batch_id, rejeu_possible=premier[0])
                sinks.write_silver(S.parse_events(batch).transform(S.with_motif_rejet), batch_id)
                premier[0] = False
            finally:
                batch.unpersist()

    return (raw.writeStream.queryName("silver_events").foreachBatch(fn).trigger(**trigger)
               .option("checkpointLocation", f"{checkpoint_base}/silver_events").start())
