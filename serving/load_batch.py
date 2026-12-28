"""Chargement batch gold -> Cassandra (livrable M2-4) : indicateurs 6, 7 et 8.

    spark-submit serving/load_batch.py [--date 2025-03-01] [--dry-run]

Lit les trois tables g2_gold.agg_* (petites : 168 + 60 + ~6 400 lignes) avec Spark, puis écrit dans
Cassandra avec le pilote Python (INSERT = upsert sur la clé primaire). Choix du pilote plutôt que du
connecteur Spark-Cassandra : volumes minuscules, aucune dépendance Maven à télécharger depuis Airflow.

Idempotent : les clés primaires sont déterministes, rejouer le job réécrit les mêmes lignes.
Chaque exécution écrit une ligne `load_batch` dans pipeline_heartbeat (supervision, D9).

Variables : CASSANDRA_HOST (défaut cassandra), CASSANDRA_PORT (9042), CASSANDRA_KEYSPACE (datapulse).
"""
from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import datetime, timezone
from typing import Callable, Iterable, Sequence

HOST = os.getenv("CASSANDRA_HOST", "cassandra")
PORT = int(os.getenv("CASSANDRA_PORT", "9042"))
KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "g2")
NETWORK_ZONE = 0      # zone_id = 0 : ensemble du réseau dans g2_gold.agg_profil_demande
HEARTBEAT_JOB = "load_batch"

log = logging.getLogger("datapulse.load_batch")

# --- Requêtes Spark (gold) ---------------------------------------------------------------------
SQL_HEATMAP = (f"SELECT jour_semaine, heure, moyenne_courses FROM g2_gold.agg_profil_demande "
               f"WHERE zone_id = {NETWORK_ZONE}")
SQL_TOP = ("SELECT date_format(mois, 'yyyy-MM') AS mois, rang, zone_id, zone, nb_courses "
           "FROM g2_gold.agg_top_zones_mois")
SQL_SPEED = "SELECT zone_id, heure, vitesse_moyenne_mph FROM g2_gold.agg_vitesse_zone_heure"

# --- Requêtes CQL (voir serving/cassandra/schema.cql) ---------------------------------------------
CQL_HEATMAP = "INSERT INTO demand_heatmap (dow, hour, avg_trips, loaded_at) VALUES (?, ?, ?, ?)"
CQL_TOP = ("INSERT INTO top_zones_month (month, rank, zone_id, zone_name, trips, loaded_at) "
           "VALUES (?, ?, ?, ?, ?, ?)")
CQL_SPEED = "INSERT INTO speed_zone_hour (zone_id, hour, avg_speed_mph, loaded_at) VALUES (?, ?, ?, ?)"
CQL_HEARTBEAT = ("INSERT INTO pipeline_heartbeat (job_name, written_at, last_window_end, rows_written) "
                 "VALUES (?, ?, ?, ?)")


# --- Mise en forme (fonctions pures, testées sans Spark ni Cassandra) -----------------------------
def _f(x) -> float | None:
    return None if x is None else float(x)


def heatmap_params(rows: Iterable, loaded_at: datetime) -> list[tuple]:
    return [(int(r["jour_semaine"]), int(r["heure"]), _f(r["moyenne_courses"]), loaded_at)
            for r in rows if r["jour_semaine"] is not None and r["heure"] is not None]


def top_params(rows: Iterable, loaded_at: datetime) -> list[tuple]:
    return [(str(r["mois"]), int(r["rang"]), int(r["zone_id"]), r["zone"] or f"zone {r['zone_id']}",
             int(r["nb_courses"]), loaded_at) for r in rows if r["mois"] is not None]


def speed_params(rows: Iterable, loaded_at: datetime) -> list[tuple]:
    return [(int(r["zone_id"]), int(r["heure"]), _f(r["vitesse_moyenne_mph"]), loaded_at)
            for r in rows if r["zone_id"] is not None and r["vitesse_moyenne_mph"] is not None]


def build_plan(heat: Sequence, top: Sequence, speed: Sequence, loaded_at: datetime):
    """[(nom, CQL, paramètres)] ; l'ordre est celui du chargement."""
    return [("demand_heatmap", CQL_HEATMAP, heatmap_params(heat, loaded_at)),
            ("top_zones_month", CQL_TOP, top_params(top, loaded_at)),
            ("speed_zone_hour", CQL_SPEED, speed_params(speed, loaded_at))]


# --- Écriture -------------------------------------------------------------------------------------
def write_plan(session, plan, executor: Callable | None = None) -> dict[str, int]:
    """Écrit chaque lot ; lève une exception à la première ligne en échec (le DAG réessaie)."""
    if executor is None:
        from cassandra.concurrent import execute_concurrent_with_args  # noqa: PLC0415
        executor = execute_concurrent_with_args
    written = {}
    for name, cql, params in plan:
        if not params:
            raise RuntimeError(f"{name} : aucune ligne à charger (g2_gold.agg_* vide ? jobs Spark non exécutés ?)")
        prepared = session.prepare(cql)
        results = executor(session, prepared, params, concurrency=32, raise_on_first_error=True)
        failed = [r for r in results if not r[0]]
        if failed:
            raise RuntimeError(f"{name} : {len(failed)} écritures en échec, première erreur : {failed[0][1]}")
        written[name] = len(params)
        log.info("%s : %d lignes upsertées", name, len(params))
    return written


def write_heartbeat(session, rows_written: int, now: datetime) -> None:
    session.execute(session.prepare(CQL_HEARTBEAT), (HEARTBEAT_JOB, now, None, rows_written))


def connect():
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    from serving.cassandra_client import connect as cassandra_connect, ensure_schema  # noqa: PLC0415
    cluster, session = cassandra_connect()
    ensure_schema(session)
    return cluster, session


def _spark_session():
    for p in (os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "spark", "batch"),
              "/opt/jobs/batch"):
        if os.path.isdir(p):
            sys.path.insert(0, p)
    from session import get_spark  # noqa: PLC0415
    return get_spark("load_batch_cassandra")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--date", help="ignoré (les agrégats couvrent tout l'historique) ; accepté pour le DAG")
    ap.add_argument("--dry-run", action="store_true", help="lit gold et affiche les comptages, sans écrire")
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s : %(message)s")

    spark = _spark_session()
    try:
        heat = [r.asDict() for r in spark.sql(SQL_HEATMAP).collect()]
        top = [r.asDict() for r in spark.sql(SQL_TOP).collect()]
        speed = [r.asDict() for r in spark.sql(SQL_SPEED).collect()]
    finally:
        spark.stop()
    log.info("lu dans gold : %d profils, %d top zones, %d vitesses", len(heat), len(top), len(speed))

    now = datetime.now(timezone.utc).replace(tzinfo=None)   # Cassandra stocke des instants UTC
    plan = build_plan(heat, top, speed, now)
    if a.dry_run:
        for name, _, params in plan:
            print(f"[dry-run] {name} : {len(params)} lignes")
        return 0

    cluster, session = connect()
    try:
        written = write_plan(session, plan)
        write_heartbeat(session, sum(written.values()), now)
    finally:
        cluster.shutdown()
    print("OK load_batch :", written)
    return 0


if __name__ == "__main__":
    sys.exit(main())
