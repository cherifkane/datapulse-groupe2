"""Tests de bout en bout du job de streaming sur une SOURCE FICHIER (pas de Kafka).

On exécute les vraies requêtes de pipeline.start_indicators (fenêtres, watermark, dédoublonnage,
checkpoint, jointure avec la référence, foreachBatch) ; seul le puits est remplacé par une
liste Python, et Kafka par un dossier de fichiers JSON. ``availableNow`` traite ce qui est
disponible puis s'arrête : un second appel avec le même checkpoint simule un redémarrage.
"""
import json

import pytest

from streaming_fixtures import spark_streaming  # noqa: F401
import contract as C
import pipeline as P
from reference import ReferenceCache
from pyspark.sql import functions as F


# --------------------------------------------------------------------------- #
# Aides
# --------------------------------------------------------------------------- #
def pick(trip, zone, hhmm, day="2025-07-01", **kw):
    return {"trip_id": trip, "event_type": "prise_en_charge", "event_time": f"{day}T{hhmm}:00",
            "pu_location_id": zone, "ingest_ts": "2026-12-12T10:00:00+00:00", "replay_loop": 0, **kw}


def drop(trip, zone, hhmm, dur, day="2025-07-01"):
    return {**pick(trip, zone, hhmm, day), "event_type": "depose", "do_location_id": 99, "duration_s": dur,
            "distance_mi": 2.0, "total_amount": 12.0}


class Pipeline:
    """Un dossier source, un dossier de checkpoint et un puits en mémoire."""

    def __init__(self, spark, tmp_path, ref=None):
        self.spark, self.src, self.ckpt = spark, tmp_path / "src", str(tmp_path / "ckpt")
        self.src.mkdir()
        self.rows: dict = {}                      # (indicateur, zone, fin) -> dernière valeur émise
        self.history: list = []                   # toutes les émissions, dans l'ordre
        self.ref = ref or ReferenceCache(load_demande=lambda s: P.S.empty_reference(s, "demande"),
                                         load_duree=lambda s: P.S.empty_reference(s, "duree"))
        self.n_files = 0

    def add(self, events, lines=None):
        self.n_files += 1
        body = [json.dumps(e) for e in events] + list(lines or [])
        (self.src / f"lot{self.n_files:03d}.json").write_text("\n".join(body) + "\n")

    def emit(self, rows, batch_id):
        fmt = "yyyy-MM-dd HH:mm"
        for r in rows.select("indicateur", "zone_id", F.date_format("debut_fenetre", fmt).alias("debut"),
                             F.date_format("fin_fenetre", fmt).alias("fin"), "valeur", "valeur_reference",
                             "ecart_pct", "nb_courses").collect():
            d = r.asDict()
            self.history.append(d)
            self.rows[(d["indicateur"], d["zone_id"], d["fin"])] = d

    def run(self):
        raw = self.spark.readStream.format("text").load(str(self.src))
        queries = P.start_indicators(raw, self.ref, self.emit, self.ckpt, {"availableNow": True})
        for q in queries:
            q.awaitTermination(300)
            assert q.exception() is None, q.exception()

    def get(self, ind, zone, fin):
        return self.rows.get((ind, zone, fin))


def ref_tables(spark):
    d, u = C.REF_DEMANDE_COLS, C.REF_DUREE_COLS
    demande = spark.createDataFrame([(10, 2, 10, 6.0), (10, 2, 11, 10.0)],       # zone 10, mardi, 10 h / 11 h
                                    f"{d['zone']} int, {d['jour']} int, {d['heure']} int, {d['moyenne']} double")
    duree = spark.createDataFrame([(30, 600.0)], f"{u['zone']} int, {u['mediane']} double")
    return ReferenceCache(load_demande=lambda s: demande, load_duree=lambda s: duree)


# --------------------------------------------------------------------------- #
# Indicateurs 1 à 5
# --------------------------------------------------------------------------- #
def test_indicators_1_to_5_on_a_stream(spark_streaming, tmp_path):
    p = Pipeline(spark_streaming, tmp_path, ref=ref_tables(spark_streaming))
    dup = pick("a", 10, "10:02")
    p.add([dup, pick("b", 10, "10:07"), pick("c", 10, "10:12"), pick("d", 20, "10:03"),
           pick("bad-zone", 264, "10:04"),                      # zone inconnue -> rejetée
           dup,                                                 # doublon (producteur « au moins une fois »)
           drop("a", 10, "10:20", 600), drop("b", 10, "10:25", 1200)]
          + [drop(f"z{i}", 30, "10:20", 900) for i in range(10)],   # 10 courses terminées zone 30 -> indicateur 5
          lines=["{ligne cassée"])                              # message illisible : ne doit pas faire tomber le job
    p.run()

    # indicateur 1 : 3 courses démarrées par la zone 10 dans [10:00, 11:00) ; le doublon n'est pas compté
    assert p.get("1", 10, "2025-07-01 11:00")["valeur"] == 3.0
    assert p.get("1", 20, "2025-07-01 11:00")["valeur"] == 1.0
    assert not [k for k in p.rows if k[1] == 264]               # zone invalide : aucune ligne
    # la prise en charge de 10:02 appartient à 12 fenêtres de 60 min (pas de 5 min)
    assert len([k for k in p.rows if k[0] == "1" and k[1] == 20]) == 12
    # indicateur 2 : réseau, fenêtre [10:00, 10:05) = 2 courses (10:02 et 10:03) / 5 min = 0,4 par minute
    r2 = p.get("2", None, "2025-07-01 10:05")
    assert r2["valeur"] == pytest.approx(0.4) and r2["nb_courses"] == 2
    # indicateur 3 : zone 10, fenêtre [10:15, 10:30) : 2 courses terminées, durée moyenne (600+1200)/2
    r3 = p.get("3", 10, "2025-07-01 10:30")
    assert r3["valeur"] == pytest.approx(900.0) and r3["nb_courses"] == 2
    # indicateur 4 : 3 courses contre une moyenne historique de 6 (mardi 10 h) -> -50 %
    r4 = p.get("4", 10, "2025-07-01 11:00")
    assert (r4["valeur"], r4["valeur_reference"]) == (3.0, 6.0) and r4["ecart_pct"] == pytest.approx(-50.0)
    # indicateur 5 : seulement à partir de 10 courses (zone 30 : 900 s contre une médiane de 600 s -> +50 %)
    r5 = p.get("5", 30, "2025-07-01 10:30")
    assert r5["ecart_pct"] == pytest.approx(50.0) and r5["nb_courses"] == 10
    assert not [k for k in p.rows if k[0] == "5" and k[1] == 10]   # zone 10 : 2 courses seulement -> pas d'indicateur 5


def test_indicators_without_reference_are_still_published(spark_streaming, tmp_path):
    """Tables g2_gold.ref_* pas encore livrées : indicateurs 1-3 publiés, écarts vides, le job ne tombe pas."""
    p = Pipeline(spark_streaming, tmp_path)
    p.add([pick("a", 10, "10:02"), drop("a", 10, "10:20", 600)])
    p.run()
    assert p.get("1", 10, "2025-07-01 11:00")["valeur"] == 1.0
    r4 = p.get("4", 10, "2025-07-01 11:00")
    assert r4["valeur_reference"] is None and r4["ecart_pct"] is None


# --------------------------------------------------------------------------- #
# Watermark, dédoublonnage et reprise après redémarrage
# --------------------------------------------------------------------------- #
def test_watermark_drops_late_events_and_state_survives_restart(spark_streaming, tmp_path):
    p = Pipeline(spark_streaming, tmp_path)
    # lot 1 : le temps simulé avance jusqu'à 11:58 -> watermark = 11:48
    p.add([pick("early", 5, "10:00"), pick("now", 5, "11:58")])
    p.run()
    assert p.get("1", 5, "2025-07-01 12:00")["valeur"] == 1.0

    # --- « redémarrage » : même checkpoint, nouveau fichier ---------------------------------
    p.history.clear()
    p.add([
        pick("late-90", 7, "09:00"),            # 2 h 58 de retard -> ignoré
        pick("late-18", 9, "11:30"),            # 28 min avant le dernier événement vu (11:58) -> ignoré
        pick("edge-out", 11, "11:47"),          # juste avant la watermark (11:48) -> ignoré
        pick("edge-in", 12, "11:49"),           # juste après la watermark -> compté
        pick("in-wm", 8, "11:55"),              # dans la tolérance de 10 min -> compté
        pick("now", 5, "11:58"),                # doublon d'un événement DÉJÀ vu avant le redémarrage
    ])
    p.run()

    # règle : un événement plus vieux que (temps simulé max - 10 min) est ignoré par TOUS les indicateurs
    for zone in (7, 9, 11):
        assert not [k for k in p.rows if k[1] == zone], f"zone {zone} : événement en retard compté à tort"
    assert p.get("1", 12, "2025-07-01 12:00")["valeur"] == 1.0                # juste dans la tolérance
    assert p.get("1", 8, "2025-07-01 12:00")["valeur"] == 1.0
    assert not [k for k in p.rows if k[0] == "2" and "2025-07-01 11:26" <= k[2] <= "2025-07-01 11:36"]
    # la zone 5 n'est pas recomptée : l'état de dédoublonnage a survécu au redémarrage (checkpoint)
    assert all(h["valeur"] == 1.0 for h in p.history if h["indicateur"] == "1" and h["zone_id"] == 5)


def test_progress_listener_reports_state_and_dropped_rows(spark_streaming, tmp_path, caplog):
    import logging
    from progress_log import ProgressLogger, summarize

    listener = ProgressLogger()
    spark_streaming.streams.addListener(listener)
    try:
        caplog.set_level(logging.INFO, logger="streaming.progress")
        p = Pipeline(spark_streaming, tmp_path)
        p.add([pick("a", 5, "11:58"), pick("old", 5, "09:00")])      # le 2e est plus vieux que la watermark
        p.run()
        import time; time.sleep(2)                                      # le listener est asynchrone
    finally:
        spark_streaming.streams.removeListener(listener)
    lines = [r.getMessage() for r in caplog.records if "[PROGRESS]" in r.getMessage() and "state_rows" in r.getMessage()]
    assert lines, "aucune ligne de progression journalisée"
    assert summarize({"name": "q", "stateOperators": [{"numRowsTotal": 7, "numRowsDroppedByWatermark": 2}]}) \
        ["dropped_by_watermark"] == 2
