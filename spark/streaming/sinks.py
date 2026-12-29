"""
sinks.py - Écritures du streaming : Iceberg (bronze, silver, gold) et Cassandra.

Règle commune : toutes les écritures sont IDEMPOTENTES. Après un crash, Spark rejoue le
dernier micro-lot depuis le checkpoint ; le rejeu ne doit ni dupliquer ni corrompre.
  * gold  : MERGE INTO sur (indicateur, zone, fin de fenêtre) -> mise à jour ;
  * silver: MERGE INTO insert-seul sur (trip_id, event_type, event_time) ;
  * bronze: puits de streaming Iceberg (il mémorise l'époque déjà validée) ;
  * Cassandra : une écriture = un upsert sur la clé primaire.
Les écritures échouées sont retentées 3 fois ; au-delà on laisse la requête échouer :
le conteneur redémarre et reprend au checkpoint plutôt que de perdre des données en silence.
"""
from __future__ import annotations

import logging
import threading
import time
from typing import Callable

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

import contract as C

LOG = logging.getLogger("streaming.sinks")


def retry(fn: Callable[[], None], what: str, attempts: int = 3, delay_s: float = 5.0) -> None:
    for i in range(1, attempts + 1):
        try:
            fn()
            return
        except Exception as exc:
            if i == attempts:
                raise
            LOG.warning("%s : échec %d/%d (%s) -> nouvel essai dans %.0f s", what, i, attempts,
                        str(exc).splitlines()[0][:150], delay_s)
            time.sleep(delay_s)


def _ts_literal(ts) -> str:
    return ts.strftime("%Y-%m-%d %H:%M:%S")


# --------------------------------------------------------------------------- #
# SQL (séparé de l'exécution pour pouvoir être relu et testé comme du texte)
# --------------------------------------------------------------------------- #
def merge_indicators_sql(target: str, source_view: str, t_min: str, t_max: str) -> str:
    """MERGE de g2_gold.indicateurs_temps_reel. Les bornes sur fin_fenetre permettent à Iceberg
    d'élaguer les partitions (days(fin_fenetre)) au lieu de lire toute la table. zone_id est
    NULL pour l'indicateur réseau : d'où l'égalité « null-safe » <=>."""
    return f"""
        MERGE INTO {target} t
        USING {source_view} s
        ON t.indicateur = s.indicateur AND t.zone_id <=> s.zone_id AND t.fin_fenetre = s.fin_fenetre
           AND t.fin_fenetre BETWEEN TIMESTAMP '{t_min}' AND TIMESTAMP '{t_max}'
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *"""


def merge_silver_sql(target: str, source_view: str, t_min: str, t_max: str) -> str:
    return f"""
        MERGE INTO {target} t
        USING {source_view} s
        ON t.trip_id = s.trip_id AND t.event_type = s.event_type AND t.event_time = s.event_time
           AND t.event_time BETWEEN TIMESTAMP '{t_min}' AND TIMESTAMP '{t_max}'
        WHEN NOT MATCHED THEN INSERT *"""


# --------------------------------------------------------------------------- #
# Cassandra : mise en forme (schéma v1.1 de Mouhamad) puis écriture
# --------------------------------------------------------------------------- #
# Les tables « current » gardent UNE ligne par zone : la dernière fenêtre. En mode update,
# un lot contient plusieurs fenêtres glissantes par zone, dont des fenêtres FUTURES presque
# vides (celle qui vient de s'ouvrir). La fenêtre « courante » est celle qui se termine un pas
# après le début de la fenêtre la plus récente du lot : c'est la dernière qui contient déjà
# presque toute son heure (ou ses 15 min) d'historique. Écrire la fenêtre qui finit le plus
# tard afficherait ~0 course en permanence.
def _slide_minutes(slide: str) -> int:
    return int(slide.split()[0])


def latest_window(rows: DataFrame, slide: str) -> DataFrame:
    """Garde, dans ``rows`` (un seul indicateur), la fenêtre courante : fin = max(début) + pas."""
    m = rows.agg(F.max("debut_fenetre").alias("_m"))
    return (rows.crossJoin(m)
                .filter(F.col("fin_fenetre") == F.col("_m") + F.expr(f"INTERVAL {_slide_minutes(slide)} MINUTES"))
                .drop("_m"))


def to_cassandra_demand(rows: DataFrame) -> DataFrame:
    """Indicateurs 1 (valeur) + 4 (référence, écart) -> demand_zone_current."""
    cur = latest_window(rows.filter((F.col("indicateur") == C.IND_1) & F.col("zone_id").isNotNull()), C.IND1_SLIDE)
    ref = (rows.filter((F.col("indicateur") == C.IND_4) & F.col("zone_id").isNotNull())
               .select("zone_id", "fin_fenetre", F.col("valeur_reference").alias("ref_valeur"),
                       F.col("ecart_pct").alias("ref_ecart")))
    return (cur.join(ref, ["zone_id", "fin_fenetre"], "left")
               .select(F.col("zone_id").cast("int").alias("zone_id"),
                       F.col("fin_fenetre").alias("window_end"),
                       F.col("valeur").cast("int").alias("trips_60m"),
                       F.col("ref_valeur").cast("double").alias("hist_ref"),
                       F.col("ref_ecart").cast("double").alias("deviation_pct"),
                       F.col("ingest_ts_max").alias("max_ingest_ts"),
                       F.col("maj_ts").alias("written_at")))


def to_cassandra_duration(rows: DataFrame) -> DataFrame:
    """Indicateurs 3 (durée moyenne, s) + 5 (médiane, écart) -> duration_zone_current (minutes)."""
    cur = latest_window(rows.filter((F.col("indicateur") == C.IND_3) & F.col("zone_id").isNotNull()), C.IND3_SLIDE)
    ref = (rows.filter((F.col("indicateur") == C.IND_5) & F.col("zone_id").isNotNull())
               .select("zone_id", "fin_fenetre", F.col("valeur_reference").alias("ref_valeur"),
                       F.col("ecart_pct").alias("ref_ecart")))
    return (cur.join(ref, ["zone_id", "fin_fenetre"], "left")
               .select(F.col("zone_id").cast("int").alias("zone_id"),
                       F.col("fin_fenetre").alias("window_end"),
                       F.col("nb_courses").cast("int").alias("trips_15m"),
                       (F.col("valeur") / 60.0).alias("avg_duration_min"),
                       (F.col("ref_valeur") / 60.0).alias("hist_median_min"),
                       F.col("ref_ecart").cast("double").alias("deviation_pct"),
                       F.col("ingest_ts_max").alias("max_ingest_ts"),
                       F.col("maj_ts").alias("written_at")))


def to_cassandra_network(rows: DataFrame) -> DataFrame:
    """Indicateur 2 -> network_rate. On n'écrit pas les fenêtres futures (fin > début max + 1 min) :
    elles ne contiennent encore que quelques secondes de données et tireraient la courbe vers le bas."""
    net = rows.filter(F.col("indicateur") == C.IND_2)
    m = net.agg(F.max("debut_fenetre").alias("_m"))
    return (net.crossJoin(m)
               .filter(F.col("fin_fenetre") <= F.col("_m") + F.expr(f"INTERVAL {_slide_minutes(C.IND2_SLIDE)} MINUTES"))
               .select(F.lit(C.NETWORK_SCOPE).alias("scope"),
                       F.col("fin_fenetre").alias("window_end"),
                       F.col("valeur").cast("double").alias("trips_per_min"),
                       F.col("ingest_ts_max").alias("max_ingest_ts"),
                       F.col("maj_ts").alias("written_at")))


def to_cassandra_heartbeat(network: DataFrame) -> DataFrame:
    """Une ligne de supervision (D9) à partir des lignes réseau écrites dans ce lot."""
    return (network.agg(F.max("window_end").alias("last_window_end"), F.count(F.lit(1)).alias("rows_written"),
                        F.max("written_at").alias("written_at"))
                   .select(F.lit(C.HEARTBEAT_JOB).alias("job_name"), "written_at", "last_window_end",
                           F.col("rows_written").cast("long")))


_cassandra = {}


def _cassandra_append(df: DataFrame, table: str) -> None:
    # INSERT = upsert sur la clé primaire : rejouer un lot est sans danger. Quelques centaines
    # de lignes au plus par micro-lot, le collect() reste petit.
    rows = [tuple(r) for r in df.collect()]
    if not rows:
        return
    from cassandra.concurrent import execute_concurrent_with_args
    from serving.cassandra_client import connect

    if "session" not in _cassandra:
        _cassandra["cluster"], _cassandra["session"] = connect()
    session = _cassandra["session"]
    cols = df.columns
    if table not in _cassandra:
        _cassandra[table] = session.prepare(
            f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))})")
    execute_concurrent_with_args(session, _cassandra[table], rows, concurrency=16, raise_on_first_error=True)


def write_cassandra(rows: DataFrame, batch_id: int) -> None:
    """Chaque requête n'écrit que les tables de ses indicateurs : 1+4, 3+5 ou 2 (+ heartbeat)."""
    inds = {r[0] for r in rows.select("indicateur").distinct().collect()}
    if C.IND_1 in inds:
        retry(lambda: _cassandra_append(to_cassandra_demand(rows), C.CASSANDRA_TABLE_DEMANDE),
              f"Cassandra demande lot {batch_id}")
    if C.IND_3 in inds:
        retry(lambda: _cassandra_append(to_cassandra_duration(rows), C.CASSANDRA_TABLE_DUREE),
              f"Cassandra durée lot {batch_id}")
    if C.IND_2 in inds:
        net = to_cassandra_network(rows).persist()
        try:
            retry(lambda: _cassandra_append(net, C.CASSANDRA_TABLE_RESEAU), f"Cassandra réseau lot {batch_id}")
            retry(lambda: _cassandra_append(to_cassandra_heartbeat(net), C.CASSANDRA_TABLE_HEARTBEAT),
                  f"Cassandra heartbeat lot {batch_id}")
        finally:
            net.unpersist()


# --------------------------------------------------------------------------- #
# Puits des indicateurs : gold (Iceberg) + Cassandra
# --------------------------------------------------------------------------- #
def _write_indicators(rows: DataFrame, batch_id: int) -> None:
    """Écrit un micro-lot d'indicateurs (schéma INDICATOR_COLUMNS) dans gold et Cassandra."""
    spark = rows.sparkSession
    rows = rows.withColumn("maj_ts", F.current_timestamp()).localCheckpoint()
    try:
        bounds = rows.agg(F.min("fin_fenetre"), F.max("fin_fenetre")).first()
        if bounds is None or bounds[0] is None:
            return                                           # lot vide
        n = rows.count()
        view = f"maj_indicateurs_{batch_id}"
        rows.createOrReplaceTempView(view)
        retry(lambda: spark.sql(merge_indicators_sql(C.T_GOLD_INDICATEURS, view,
                                                     _ts_literal(bounds[0]), _ts_literal(bounds[1]))),
              f"MERGE gold lot {batch_id}")
        if C.CASSANDRA_ENABLED:
            write_cassandra(rows, batch_id)
        LOG.info("lot %d : %d lignes d'indicateurs écrites (gold%s)", batch_id, n,
                 " + Cassandra" if C.CASSANDRA_ENABLED else "")
        spark.catalog.dropTempView(view)
    finally:
        rows.unpersist()


# --------------------------------------------------------------------------- #
# Puits du silver (événements nettoyés + quarantaine)
# --------------------------------------------------------------------------- #
SILVER_COLUMNS = ["trip_id", "event_type", "event_time", "pu_location_id", "do_location_id", "duration_s",
                  "distance_mi", "total_amount", "ingest_ts", "replay_loop"]


def write_silver(classified: DataFrame, batch_id: int) -> None:
    """``classified`` = événements parsés + colonne motif_rejet (voir stream_common)."""
    spark = classified.sparkSession
    classified = classified.persist()
    try:
        rejects = (classified.filter(F.col("motif_rejet").isNotNull())
                   .select("valeur", "motif_rejet",
                           *[F.col(c).alias(f"kafka_{c}") for c in ("partition", "offset") if c in classified.columns])
                   .withColumn("quarantine_ts", F.current_timestamp()))
        valid = (classified.filter(F.col("motif_rejet").isNull())
                 .select(*SILVER_COLUMNS,
                         *[F.col(c).alias(f"kafka_{c}") for c in ("partition", "offset") if c in classified.columns])
                 .dropDuplicates(["trip_id", "event_type", "event_time"]))   # doublons DANS le lot
        counts = {r["motif_rejet"]: r["count"] for r in classified.groupBy("motif_rejet").count().collect()}
        n_valid = counts.pop(None, 0)
        if n_valid:
            b = valid.agg(F.min("event_time"), F.max("event_time")).first()
            view = f"silver_lot_{batch_id}"
            valid.createOrReplaceTempView(view)
            retry(lambda: spark.sql(merge_silver_sql(C.T_SILVER_EVENTS, view, _ts_literal(b[0]), _ts_literal(b[1]))),
                  f"MERGE silver lot {batch_id}")
            spark.catalog.dropTempView(view)
        if counts:
            retry(lambda: rejects.writeTo(C.T_SILVER_QUARANTINE).append(), f"quarantaine lot {batch_id}")
        LOG.info("lot %d : %d événements valides, rejets par motif : %s", batch_id, n_valid, counts or "aucun")
    finally:
        classified.unpersist()


# Trois requêtes (1+4, 2, 3+5) écrivent dans la même table : Iceberg refuse les commits simultanés.
_VERROU_GOLD = threading.Lock()


def write_indicators(rows: DataFrame, batch_id: int) -> None:
    """Une écriture à la fois, sur la dernière version de la table."""
    with _VERROU_GOLD:
        rows.sparkSession.sql(f"REFRESH TABLE {C.T_GOLD_INDICATEURS}")
        _write_indicators(rows, batch_id)


# --------------------------------------------------------------------------- #
# Puits du bronze (message Kafka tel quel)
# --------------------------------------------------------------------------- #
def merge_bronze_sql(target: str, source_view: str, t_min: str, t_max: str) -> str:
    return f"""
        MERGE INTO {target} t
        USING {source_view} s
        ON t.topic = s.topic AND t.`partition` = s.`partition` AND t.`offset` = s.`offset`
           AND t.horodatage_kafka >= TIMESTAMP '{t_min}'
           AND t.horodatage_kafka < TIMESTAMP '{t_max}' + INTERVAL 1 SECOND
        WHEN NOT MATCHED THEN INSERT *"""


def write_bronze(batch: DataFrame, batch_id: int, rejeu_possible: bool) -> None:
    lignes = batch.select(F.col("key").cast("string").alias("cle"), F.col("value").cast("string").alias("valeur"),
                          "topic", "partition", "offset", F.col("timestamp").alias("horodatage_kafka"))
    bornes = lignes.agg(F.min("horodatage_kafka"), F.max("horodatage_kafka")).first()
    if bornes is None or bornes[0] is None:
        return                                               # lot vide
    if not rejeu_possible:
        retry(lambda: lignes.writeTo(C.T_BRONZE_EVENTS).append(), f"bronze lot {batch_id}")
        return
    vue = f"bronze_lot_{batch_id}"
    lignes.createOrReplaceTempView(vue)
    retry(lambda: batch.sparkSession.sql(merge_bronze_sql(C.T_BRONZE_EVENTS, vue, _ts_literal(bornes[0]),
                                                          _ts_literal(bornes[1]))),
          f"MERGE bronze lot {batch_id}")
    batch.sparkSession.catalog.dropTempView(vue)
