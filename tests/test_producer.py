"""Producteur : contrat d'événement, cadence et reprise (sans Kafka ni HDFS)."""
import gzip
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingestion"))
pytest.importorskip("requests")
import producer as p  # noqa: E402

LINES = ["1751328000,0,7,161,,,,\n", "1751328100,1,7,161,237,100,1.5,12.0\n"]


class Fake:
    def __init__(self):
        self.messages = []

    def produce(self, topic, key, value, on_delivery):
        self.messages.append((key, json.loads(value)))

    def poll(self, t):
        return 0


class Clock:
    t = 0.0

    def __call__(self):
        return self.t

    def sleep(self, s):
        self.t += s


def test_contrat_evenement():
    sim, key, value = p.build_event(LINES[1], 1, "x")
    ev = json.loads(value)
    assert key == b"161" and ev["event_type"] == "depose" and ev["duration_s"] == 100
    assert ev["event_time"] == "2025-08-05T00:01:40" and ev["trip_id"].endswith("-7-1")


def test_cadence_et_reprise(tmp_path):
    f = tmp_path / "part.gz"
    with gzip.open(f, "wt") as out:
        out.writelines(LINES)
    clock, fake = Clock(), Fake()
    replay = p.Replay(fake, clock=clock, sleep=clock.sleep, save=lambda s: None)
    state = {"loop": 0, "part": 0, "line": 0}
    replay.play(str(f), state)
    assert state["line"] == 2 and len(fake.messages) == 2
    assert clock.t == pytest.approx(100 / p.SPEED, abs=0.01)
    replay.play(str(f), state)          # déjà lu : rien n'est renvoyé
    assert len(fake.messages) == 2
