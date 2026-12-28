#!/usr/bin/env python3
"""Producteur Kafka permanent (192 Mo) : rejoue juillet 2025 préparé par spark/batch/prepare_replay.py.

Lit les fichiers gzip un par un depuis HDFS (WebHDFS), émet deux événements par course au
rythme REPLAY_SPEED, reboucle en décalant de 35 jours et mémorise sa position dans HDFS.
Dépendances : confluent-kafka et requests seulement (disponibles sur le serveur).
"""
import gzip
import json
import logging
import os
import signal
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone

import requests

LOG = logging.getLogger("producer")
EPOCH = datetime(1970, 1, 1)
FILE_TAG = "yellow_tripdata_2025-07"

WEBHDFS = os.getenv("WEBHDFS_URL", "http://namenode:9870").rstrip("/")
HDFS_USER = os.getenv("HDFS_USER", "g2")
BASE = "/datalake/g2"
REPLAY_DIR = f"{BASE}/replay"
STATE_PATH = f"{BASE}/replay_state/producer.json"
TOPIC = os.getenv("KAFKA_TOPIC") or os.getenv("KAFKA_TOPIC_PREFIX", "g2.") + "events"
SPEED = float(os.getenv("REPLAY_SPEED", "20"))
SHIFT_S = 35 * 86400
MAX_CATCHUP_S = 30.0

stop = False


def url(path: str) -> str:
    return f"{WEBHDFS}/webhdfs/v1{path}"


def list_parts() -> list:
    r = requests.get(url(REPLAY_DIR), params={"op": "LISTSTATUS", "user.name": HDFS_USER}, timeout=30)
    r.raise_for_status()
    names = [f["pathSuffix"] for f in r.json()["FileStatuses"]["FileStatus"]]
    if "_SUCCESS" not in names:
        return []                       # préparation en cours ou échouée
    return sorted(n for n in names if n.startswith("part-"))


def download(name: str, dest) -> None:
    with requests.get(url(f"{REPLAY_DIR}/{name}"), params={"op": "OPEN", "user.name": HDFS_USER},
                      stream=True, timeout=120) as r:
        r.raise_for_status()
        dest.seek(0)
        dest.truncate()
        for chunk in r.iter_content(256 * 1024):
            dest.write(chunk)
        dest.flush()


def load_state() -> dict:
    try:
        r = requests.get(url(STATE_PATH), params={"op": "OPEN", "user.name": HDFS_USER}, timeout=30)
        if r.status_code == 200:
            return r.json()
    except (requests.RequestException, ValueError) as exc:
        LOG.warning("état illisible (%s), départ à zéro", exc)
    return {"loop": 0, "part": 0, "line": 0}


def save_state(state: dict) -> None:
    try:
        r = requests.put(url(STATE_PATH), params={"op": "CREATE", "overwrite": "true", "user.name": HDFS_USER},
                         allow_redirects=False, timeout=30)
        requests.put(r.headers["Location"], data=json.dumps(state), timeout=30).raise_for_status()
    except (requests.RequestException, KeyError) as exc:
        LOG.warning("sauvegarde de l'état impossible : %s", exc)


def build_event(line: str, loop: int, ingest_iso: str):
    """Ligne CSV -> (temps simulé en secondes, clé, valeur) selon le contrat d'événement."""
    t, typ, row, pu, do, dur, dist, amt = line.rstrip("\n").split(",")
    sim = int(t) + loop * SHIFT_S
    ev = {"trip_id": f"{FILE_TAG}-{row}-{loop}",
          "event_type": "depose" if typ == "1" else "prise_en_charge",
          "event_time": (EPOCH + timedelta(seconds=sim)).isoformat(),
          "pu_location_id": int(pu)}
    if typ == "1":
        ev.update(do_location_id=int(do), duration_s=int(dur),
                  distance_mi=float(dist) if dist else None, total_amount=float(amt) if amt else None)
    ev.update(ingest_ts=ingest_iso, replay_loop=loop)
    return sim, pu.encode(), json.dumps(ev, separators=(",", ":")).encode()


class Replay:
    def __init__(self, producer, clock=time.monotonic, sleep=time.sleep, save=save_state):
        self.producer, self.clock, self.sleep, self.save = producer, clock, sleep, save
        self.anchor = None              # (horloge réelle, temps simulé) de référence
        self.sent = self.delivered = self.failed = 0
        self.last_log, self.last_sent, self.last_save = clock(), 0, clock()

    def on_delivery(self, err, msg):
        if err is None:
            self.delivered += 1
        else:
            self.failed += 1

    def wait_until_due(self, sim: int) -> None:
        now = self.clock()
        if self.anchor is None:
            self.anchor = (now, sim)
        due = self.anchor[0] + (sim - self.anchor[1]) / SPEED
        if now - due > MAX_CATCHUP_S:   # panne prolongée : pas de rafale
            self.anchor = (now, sim)
            return
        while due > self.clock() and not stop:
            self.producer.poll(0)
            self.sleep(max(0.0, min(due - self.clock(), 0.2)))

    def send(self, key: bytes, value: bytes) -> None:
        while not stop:
            try:
                self.producer.produce(TOPIC, key=key, value=value, on_delivery=self.on_delivery)
                self.sent += 1
                self.producer.poll(0)
                return
            except BufferError:
                self.producer.poll(0.5)

    def play(self, path: str, state: dict) -> None:
        with gzip.open(path, "rt", encoding="ascii") as f:
            for i, line in enumerate(f):
                if i < state["line"]:
                    continue
                sim, key, value = build_event(line, state["loop"], datetime.now(timezone.utc).isoformat(
                    timespec="milliseconds"))
                self.wait_until_due(sim)
                if stop:
                    return
                self.send(key, value)
                state["line"] = i + 1
                now = self.clock()
                if now - self.last_log >= 10:
                    LOG.info("[RATE] %.1f ev/s sent=%d delivered=%d failed=%d sim_time=%s loop=%d",
                             (self.sent - self.last_sent) / (now - self.last_log), self.sent, self.delivered,
                             self.failed, (EPOCH + timedelta(seconds=sim)).isoformat(), state["loop"])
                    self.last_log, self.last_sent = now, self.sent
                if now - self.last_save >= 30:
                    self.save(state)
                    self.last_save = now


def _stop(*_):
    global stop
    stop = True


def main() -> int:
    from confluent_kafka import Producer

    logging.basicConfig(level=logging.INFO, stream=sys.stdout, format="%(asctime)s %(levelname)s %(message)s")
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    parts = []
    while not parts and not stop:
        try:
            parts = list_parts()
        except requests.RequestException as exc:
            LOG.warning("HDFS : %s", exc)
        if not parts:
            LOG.info("en attente de %s (lancer le DAG g2_preparer_rejeu)", REPLAY_DIR)
            time.sleep(60)
    if stop:
        return 0
    producer = Producer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"),
                         "client.id": "g2-producer", "acks": "all", "enable.idempotence": True,
                         "message.timeout.ms": 0, "linger.ms": 50, "compression.type": "lz4",
                         "queue.buffering.max.kbytes": 16384})
    replay, state = Replay(producer), load_state()
    LOG.info("rejeu x%s vers %s, reprise %s", SPEED, TOPIC, state)
    with tempfile.NamedTemporaryFile(suffix=".gz") as tmp:
        while not stop:
            if state["part"] >= len(parts):
                state.update(loop=state["loop"] + 1, part=0, line=0)
                replay.anchor = None    # le trou entre deux boucles n'est pas attendu
            try:
                download(parts[state["part"]], tmp)
            except requests.RequestException as exc:
                LOG.warning("téléchargement : %s", exc)
                time.sleep(10)
                continue
            replay.play(tmp.name, state)
            if not stop:
                state.update(part=state["part"] + 1, line=0)
    producer.flush(5)
    save_state(state)
    return 0


if __name__ == "__main__":
    sys.exit(main())
