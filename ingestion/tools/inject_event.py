#!/usr/bin/env python3
"""
inject_event.py - Injecte à la main des événements de test dans Kafka (test du retard, G3-4 / vidéo).

Exemple : une prise en charge zone 2 (Jamaica Bay, presque jamais utilisée) en retard de 90 min
par rapport au temps simulé courant, puis une autre « à l'heure » :

    python inject_event.py --bootstrap localhost:9092 --zone 2 --sim-now "2025-08-05T14:30:00" --late-min 90
    python inject_event.py --bootstrap localhost:9092 --zone 2 --sim-now "2025-08-05T14:30:00" --late-min 3

--sim-now = temps simulé courant (visible dans les journaux du producteur : sim_time=...).
Les événements ont un trip_id préfixé TEST- : faciles à retrouver (et à exclure) dans silver.
"""
import argparse
import json
import uuid
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default="trips")
    ap.add_argument("--zone", type=int, default=2)
    ap.add_argument("--sim-now", required=True, help="temps simulé courant, ISO 8601 local")
    ap.add_argument("--late-min", type=float, default=90.0, help="retard de l'événement, en minutes simulées")
    a = ap.parse_args()
    t = datetime.fromisoformat(a.sim_now) - timedelta(minutes=a.late_min)
    ev = {"trip_id": f"TEST-{uuid.uuid4().hex[:8]}", "event_type": "prise_en_charge",
          "event_time": t.isoformat(timespec="seconds"), "pu_location_id": a.zone,
          "ingest_ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds"), "replay_loop": -1}
    p = Producer({"bootstrap.servers": a.bootstrap, "enable.idempotence": True})
    p.produce(a.topic, key=str(a.zone).encode(), value=json.dumps(ev, separators=(",", ":")).encode())
    p.flush(10)
    print("injecté :", json.dumps(ev))


if __name__ == "__main__":
    main()
