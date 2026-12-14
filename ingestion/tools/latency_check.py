#!/usr/bin/env python3
"""
latency_check.py - Fraîcheur et latence de bout en bout (G3-1 / G3-4).

    pip install cassandra-driver
    python latency_check.py --host localhost --samples 20

Lit les dernières lignes de network_rate et en déduit :
  - latence = maj_ts - ingest_ts : temps entre l'émission du message par le producteur
    (ingest_ts, temps RÉEL) et son apparition dans Cassandra (maj_ts) ;
  - fraîcheur = maintenant - max(ingest_ts) : âge de la donnée la plus récente (seuil : < 5 min).
"""
import argparse
import statistics
from datetime import datetime, timezone

from cassandra.cluster import Cluster


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="localhost")
    ap.add_argument("--keyspace", default="datapulse")
    ap.add_argument("--samples", type=int, default=20)
    a = ap.parse_args()
    s = Cluster([a.host]).connect(a.keyspace)
    rows = list(s.execute("SELECT window_end, max_ingest_ts, written_at FROM network_rate WHERE scope='nyc' LIMIT %s", (a.samples,)))
    if not rows:
        raise SystemExit("network_rate est vide : le streaming tourne-t-il ?")
    utc = lambda d: d.replace(tzinfo=timezone.utc)      # le driver renvoie des datetimes UTC « naïfs »
    lat = [(utc(r.written_at) - utc(r.max_ingest_ts)).total_seconds() for r in rows if r.max_ingest_ts and r.written_at]
    age = (datetime.now(timezone.utc) - max(utc(r.max_ingest_ts) for r in rows if r.max_ingest_ts)).total_seconds()
    print(f"échantillon : {len(lat)} fenêtres récentes")
    print(f"latence max_ingest_ts -> written_at : min {min(lat):.1f} s, médiane {statistics.median(lat):.1f} s, max {max(lat):.1f} s")
    print(f"fraîcheur (âge de la donnée la plus récente) : {age:.0f} s  ->  {'OK (< 5 min)' if age < 300 else 'TROP ANCIENNE'}")


if __name__ == "__main__":
    main()
