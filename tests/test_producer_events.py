"""Tests du producteur Kafka (G3-3) : contrat d'événement, ordre, clé, boucle, reprise.

Aucun broker n'est nécessaire : le producteur Kafka est remplacé par un faux qui enregistre
les messages, et l'horloge est simulée pour vérifier le cadencement sans attendre.
"""
import json
from datetime import datetime, timedelta

import numpy as np
import pytest

from streaming_fixtures import sample_parquet  # noqa: F401
import producer as P


# --------------------------------------------------------------------------- #
# Aides
# --------------------------------------------------------------------------- #
class FakeProducer:
    """Enregistre ce qui serait envoyé à Kafka ; ``fail_first`` simule une file locale pleine."""

    def __init__(self, fail_first=0, clock=None):
        self.messages, self.stamps, self.polls, self.flushed = [], [], 0, 0
        self.fail_first, self.clock = fail_first, clock

    def produce(self, topic, key=None, value=None, on_delivery=None):
        if self.fail_first > 0:
            self.fail_first -= 1
            raise BufferError("queue full")
        self.messages.append((topic, key, json.loads(value)))
        if self.clock:
            self.stamps.append(self.clock())

    def poll(self, timeout=0):
        self.polls += 1
        return 0

    def flush(self, timeout=None):
        self.flushed += 1
        return 0


def replay(cfg, tr, sch, n_events, start_loop=0, start_pos=0, fake=None, **kw):
    fake = fake or FakeProducer()
    rp = P.ReplayProducer(cfg, tr, sch, fake, **kw)
    rp.run(start_loop=start_loop, start_pos=start_pos, max_events=n_events)
    return rp, fake


@pytest.fixture()
def fast_cfg(tmp_path):
    # vitesse énorme : aucune attente, on teste l'ordre et le contenu, pas le temps
    return P.Config(replay_speed=1e9, state_file=str(tmp_path / "state.json"), log_interval_s=3600)


@pytest.fixture()
def data(sample_parquet):
    tr = P.load_trips(sample_parquet)
    return tr, P.build_schedule(tr)


# --------------------------------------------------------------------------- #
# Chargement et planning
# --------------------------------------------------------------------------- #
def test_anomalies_that_would_break_the_replay_are_dropped(data):
    tr, _ = data
    assert (tr.do_ts > tr.pu_ts).all()                         # jamais de dépose avant la prise en charge
    assert (tr.pu_ts >= tr.month_start_s).all()                # pas de date hors du mois
    assert tr.stats["courses_rejouees"] == tr.n < tr.stats["lignes_fichier"]
    assert tr.stats["ecartees_valeur_manquante"] > 0 and tr.stats["ecartees_depose_avant_prise_en_charge"] > 0


def test_two_events_per_trip_sorted_by_time(data):
    tr, sch = data
    assert sch.n == 2 * tr.n
    assert (np.diff(sch.time) >= 0).all()                      # triés par horodatage
    for k in (0, tr.n // 2, tr.n - 1):                         # chaque course : 1 prise en charge + 1 dépose
        types = sorted(sch.type[sch.trip == k])
        assert types == [0, 1]
    # à heure égale la prise en charge passe avant la dépose
    same = np.nonzero((np.diff(sch.time) == 0) & (sch.trip[:-1] == sch.trip[1:]))[0]
    assert all(sch.type[i] == 0 and sch.type[i + 1] == 1 for i in same)


def test_event_contract_and_message_key(data, fast_cfg):
    tr, sch = data
    _, fake = replay(fast_cfg, tr, sch, 400)
    by_trip = {}
    for topic, key, ev in fake.messages:
        assert topic == "trips"
        assert key == str(ev["pu_location_id"]).encode()       # clé = zone de départ, en texte
        assert set(ev) >= {"trip_id", "event_type", "event_time", "pu_location_id", "ingest_ts", "replay_loop"}
        datetime.fromisoformat(ev["event_time"])               # ISO 8601, sans fuseau (heure locale simulée)
        assert datetime.fromisoformat(ev["event_time"]).tzinfo is None
        assert datetime.fromisoformat(ev["ingest_ts"]).utcoffset() == timedelta(0)   # temps réel en UTC
        if ev["event_type"] == "depose":
            assert {"do_location_id", "duration_s", "distance_mi", "total_amount"} <= set(ev)
            assert ev["duration_s"] > 0
        else:
            assert ev["event_type"] == "prise_en_charge"
            assert not {"do_location_id", "duration_s", "total_amount"} & set(ev)
        by_trip.setdefault(ev["trip_id"], []).append((key, ev["event_type"], ev["event_time"]))
    complete = [v for v in by_trip.values() if len(v) == 2]
    assert complete, "au moins une course complète attendue dans les 400 premiers événements"
    for (k1, t1, e1), (k2, t2, e2) in complete:
        assert k1 == k2                                        # même clé => même partition
        assert (t1, t2) == ("prise_en_charge", "depose") and e1 <= e2   # et dans l'ordre


def test_trip_id_format(data, fast_cfg):
    tr, sch = data
    _, fake = replay(fast_cfg, tr, sch, 5)
    for _, _, ev in fake.messages:
        fichier, ligne, boucle = ev["trip_id"].rsplit("-", 2)
        assert fichier == "yellow_tripdata_2025-07" and int(ligne) >= 0 and int(boucle) == 0


def test_nan_amounts_become_json_null(data):
    tr, sch = data
    tr.amt[0] = float("nan")
    i = int(np.nonzero((sch.trip == 0) & (sch.type == 1))[0][0])
    ev = P.build_event(tr, sch, i, 0, 35 * 86400, "2026-01-01T00:00:00+00:00")
    assert ev["total_amount"] is None
    json.loads(P.encode_event(ev)[1])                          # JSON valide (pas de NaN)


# --------------------------------------------------------------------------- #
# Boucle (+35 jours) et reprise
# --------------------------------------------------------------------------- #
def test_loop_shifts_by_five_weeks_and_time_keeps_increasing(data, fast_cfg):
    tr, sch = data
    n = sch.n
    _, fake = replay(fast_cfg, tr, sch, n + 200)               # tout le mois + le début de la boucle 1
    evs = [e for _, _, e in fake.messages]
    times = [datetime.fromisoformat(e["event_time"]) for e in evs]
    assert times == sorted(times), "le temps simulé ne doit jamais reculer, même au passage de boucle"
    first, second = evs[0], evs[n]
    assert (first["replay_loop"], second["replay_loop"]) == (0, 1)
    t0, t1 = times[0], times[n]
    assert t1 - t0 == timedelta(days=35)
    assert t0.weekday() == t1.weekday()                        # même jour de semaine
    assert second["trip_id"].endswith("-1") and second["trip_id"][:-1] == first["trip_id"][:-1]


def test_resume_from_state_gives_same_sequence_as_uninterrupted_run(data, fast_cfg):
    tr, sch = data
    _, whole = replay(fast_cfg, tr, sch, 120)
    rp1, part1 = replay(fast_cfg, tr, sch, 50)
    loop, pos = P.load_state(fast_cfg.state_file, tr.file_tag, sch.n)     # état écrit à l'arrêt
    assert (loop, pos) == (0, 50)
    _, part2 = replay(fast_cfg, tr, sch, 70, start_loop=loop, start_pos=pos)
    strip = lambda f: [(k, {x: v for x, v in e.items() if x != "ingest_ts"}) for _, k, e in f.messages]
    assert strip(part1) + strip(part2) == strip(whole)


def test_state_of_another_file_or_corrupt_state_is_ignored(tmp_path):
    p = tmp_path / "s.json"
    P.save_state(str(p), "autre_fichier", 3, 10, 20)
    assert P.load_state(str(p), "yellow_tripdata_2025-07", 1000) == (0, 0)
    p.write_text("{pas du json")
    assert P.load_state(str(p), "yellow_tripdata_2025-07", 1000) == (0, 0)
    assert P.load_state(str(tmp_path / "absent.json"), "x", 10) == (0, 0)


# --------------------------------------------------------------------------- #
# Cadencement et robustesse
# --------------------------------------------------------------------------- #
def test_pacing_follows_the_schedule_without_drift(data, tmp_path):
    """Horloge simulée : l'événement i doit partir à (t_i - t_0) / vitesse, à 50 ms près."""
    tr, sch = data
    now = [1000.0]
    clock = lambda: now[0]
    sleep = lambda s: now.__setitem__(0, now[0] + s)
    cfg = P.Config(replay_speed=500.0, state_file=str(tmp_path / "s.json"), log_interval_s=3600)
    fake = FakeProducer(clock=clock)
    rp = P.ReplayProducer(cfg, tr, sch, fake, clock=clock, sleep=sleep)
    rp.run(max_events=600)
    rel = (sch.time[:600] - sch.time[0]) / 500.0
    sent_at = np.array(fake.stamps) - 1000.0
    lag = sent_at - rel
    assert (lag >= -1e-9).all() and lag.max() < 0.06           # jamais en avance, retard <= 1 pas de sommeil
    assert rel[-1] > 1.0                                        # le test a bien « attendu » en temps simulé


def test_late_start_does_not_burst(data, tmp_path):
    """Après un long arrêt (horloge qui saute), on ré-ancre au lieu d'envoyer une rafale."""
    tr, sch = data
    now = [0.0]
    cfg = P.Config(replay_speed=100.0, state_file=str(tmp_path / "s.json"), log_interval_s=3600, max_catchup_s=30)
    fake = FakeProducer(clock=lambda: now[0])

    def sleep(s):
        now[0] += s
        if len(fake.messages) == 10 and now[0] < 5000:
            now[0] += 5000                                      # « le conteneur a été gelé 5000 s »

    rp = P.ReplayProducer(cfg, tr, sch, fake, clock=lambda: now[0], sleep=sleep)
    rp.run(max_events=60)
    gaps = np.diff(fake.stamps[10:])
    assert gaps.max() < 100 and len(fake.messages) == 60       # pas de rafale de milliers d'événements d'un coup


def test_buffer_full_is_retried_not_lost(data, fast_cfg):
    tr, sch = data
    fake = FakeProducer(fail_first=3)
    rp, _ = replay(fast_cfg, tr, sch, 10, fake=fake)
    assert len(fake.messages) == 10 and fake.polls >= 3         # file pleine -> poll puis nouvel essai


def test_graceful_stop_flushes_and_saves_state(data, fast_cfg):
    tr, sch = data
    rp, fake = replay(fast_cfg, tr, sch, 25)
    assert fake.flushed == 1                                    # arrêt propre : envois en attente vidés
    assert P.load_state(fast_cfg.state_file, tr.file_tag, sch.n) == (0, 25)


def test_delivery_callbacks_count_per_partition(data, fast_cfg):
    tr, sch = data
    rp = P.ReplayProducer(fast_cfg, tr, sch, FakeProducer())

    class Msg:
        def __init__(self, p): self.p = p
        def partition(self): return self.p

    for p in (0, 0, 1, 2, 2, 2):
        rp.on_delivery(None, Msg(p))
    rp.on_delivery("boom", None)
    assert rp.per_partition == {0: 2, 1: 1, 2: 3} and rp.delivered == 6 and rp.failed == 1


# --------------------------------------------------------------------------- #
# Choix de la vitesse de rejeu
# --------------------------------------------------------------------------- #
def test_analyze_rates_on_a_known_pattern():
    t = np.arange(0, 86400 * 3, 2, dtype=np.int64)              # 1 événement toutes les 2 s simulées (0,5 ev/s)
    rows = P.analyze_rates(t, speeds=[10, 20, 40])
    for r in rows:
        assert r["min"] == pytest.approx(0.5 * r["speed"], rel=0.02)   # débit réel = 0,5 x vitesse
    assert P.recommend_speed(rows, min_rate=12.0) == 40.0   # 20 x 0,5 = 10 < 12 ; 40 x 0,5 = 20 >= 12
    assert P.recommend_speed(rows, min_rate=1000.0) is None


def test_dry_run_prints_events(sample_parquet, monkeypatch, capsys):
    monkeypatch.setenv("REPLAY_FILE", sample_parquet)
    assert P.main(["--dry-run", "--max-events", "4"]) == 0
    out = capsys.readouterr().out
    lines = [l for l in out.splitlines() if l.startswith("[trips] key=")]
    assert len(lines) == 4 and '"event_type":"prise_en_charge"' in lines[0]
