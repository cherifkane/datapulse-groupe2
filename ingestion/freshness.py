"""Fraîcheur réelle d'un job, lue dans la table Cassandra pipeline_heartbeat (livrable D3-2).

Chaque job écrit une ligne (job_name, written_at, last_window_end, rows_written) ; `written_at` est
l'horloge RÉELLE posée par Spark à l'écriture (pas le temps simulé). On compare donc son âge à un
seuil, en minutes d'horloge réelle.

Usage manuel (depuis le conteneur Airflow, ou dans verify.sh) :
    python /opt/ingestion/freshness.py --job streaming_indicators --max-age-minutes 5
Code de sortie : 0 si frais, 1 si périmé ou absent, 2 si Cassandra est illisible.
"""
from __future__ import annotations

import argparse
import os
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable

DEFAULT_JOB = "streaming_indicators"   # nom écrit par le job de streaming (spark/streaming/contract.py)
CLOCK_SKEW_TOLERANCE_MIN = 2.0         # au-delà, un horodatage « dans le futur » signale un problème de fuseau


class StaleHeartbeat(Exception):
    """Le job n'a pas écrit récemment (ou jamais)."""


class CassandraUnavailable(Exception):
    """Impossible de lire Cassandra (service arrêté, nom d'hôte inconnu, schéma absent...)."""


@dataclass(frozen=True)
class Freshness:
    job_name: str
    age_minutes: float | None
    max_age_minutes: float
    message: str


def _as_utc(ts: datetime) -> datetime:
    """Cassandra renvoie des datetimes naïfs en UTC : on les marque explicitement."""
    return ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts.astimezone(timezone.utc)


def evaluate(job_name: str, row: dict | None, max_age_minutes: float, now: datetime | None = None) -> Freshness:
    """Retourne le résultat si le job est frais, sinon lève StaleHeartbeat."""
    now = now or datetime.now(timezone.utc)
    if row is None or row.get("written_at") is None:
        raise StaleHeartbeat(f"{job_name} : aucune ligne dans pipeline_heartbeat (le job n'a jamais écrit)")
    age = (now - _as_utc(row["written_at"])).total_seconds() / 60
    if age < -CLOCK_SKEW_TOLERANCE_MIN:
        raise StaleHeartbeat(f"{job_name} : written_at est {abs(age):.1f} min dans le futur "
                             "(vérifier le fuseau : toutes les sessions Spark doivent être en UTC)")
    if age > max_age_minutes:
        raise StaleHeartbeat(f"{job_name} : dernière écriture il y a {age:.1f} min "
                             f"(seuil : {max_age_minutes:g} min)")
    return Freshness(job_name, age, max_age_minutes,
                     f"{job_name} : dernière écriture il y a {max(age, 0):.1f} min (seuil : {max_age_minutes:g} min)")


def fetch_heartbeat(job_name: str, host: str | None = None, port: int | None = None,
                    keyspace: str | None = None) -> dict | None:
    """Lit la ligne du job dans Cassandra (import tardif : le pilote n'est requis qu'ici)."""
    host = host or os.getenv("CASSANDRA_HOST", "cassandra")
    port = port or int(os.getenv("CASSANDRA_PORT", "9042"))
    keyspace = keyspace or os.getenv("CASSANDRA_KEYSPACE", "g2")
    cluster = None
    try:
        sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        from serving.cassandra_client import connect  # noqa: PLC0415
        cluster, session = connect(host, keyspace, port=port)
        row = session.execute(
            "SELECT job_name, written_at, last_window_end, rows_written FROM pipeline_heartbeat "
            "WHERE job_name = %s", (job_name,)).one()
    except Exception as exc:  # noqa: BLE001 : toute panne de lecture est rapportée de la même façon
        raise CassandraUnavailable(
            f"impossible de lire Cassandra ({host}:{port}, keyspace {keyspace}) : "
            f"{type(exc).__name__} {exc}. Le service cassandra tourne-t-il (docker compose ps) "
            "et le schéma serving/cassandra/schema.cql est-il chargé ?") from exc
    finally:
        if cluster is not None:
            cluster.shutdown()
    return None if row is None else {"job_name": row.job_name, "written_at": row.written_at,
                                     "last_window_end": row.last_window_end,
                                     "rows_written": row.rows_written}


def check(job_name: str = DEFAULT_JOB, max_age_minutes: float = 5,
          fetch: Callable[[str], dict | None] | None = None, now: datetime | None = None) -> Freshness:
    fetch = fetch or fetch_heartbeat   # résolu à l'appel : facilite les tests
    return evaluate(job_name, fetch(job_name), max_age_minutes, now)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--job", default=DEFAULT_JOB)
    ap.add_argument("--max-age-minutes", type=float, default=5)
    a = ap.parse_args(argv)
    try:
        print("OK     " + check(a.job, a.max_age_minutes).message)
        return 0
    except StaleHeartbeat as exc:
        print(f"ÉCHEC  {exc}", file=sys.stderr)
        return 1
    except CassandraUnavailable as exc:
        print(f"ERREUR {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
