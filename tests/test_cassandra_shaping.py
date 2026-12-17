"""Mise en forme des lignes pour le schéma Cassandra v1.1 (demand_zone_current, duration_zone_current,
network_rate, pipeline_heartbeat). Pas de Cassandra ici : on vérifie les DataFrames envoyés."""
from datetime import datetime as D

from streaming_fixtures import spark_streaming  # noqa: F401
import sinks
import contract as C
from stream_common import INDICATOR_COLUMNS

SCHEMA = ("indicateur string, zone_id int, debut_fenetre timestamp, fin_fenetre timestamp, valeur double, "
          "valeur_reference double, ecart_pct double, nb_courses long, ingest_ts_max timestamp, maj_ts timestamp")
ING, MAJ = D(2026, 12, 12, 10, 0, 5), D(2026, 12, 12, 10, 0, 20)


def df(spark, rows):
    full = [(i, z, a, b, v, r, e, n, ING, MAJ) for (i, z, a, b, v, r, e, n) in rows]
    out = spark.createDataFrame(full, SCHEMA)
    assert [c for c in out.columns if c != "maj_ts"] == INDICATOR_COLUMNS
    return out


def test_demand_keeps_current_window_not_future_one(spark_streaming):
    # Fenêtres 60 min / pas 5 min. Plus récente ouverte : début 12:00 (fin 13:00, presque vide).
    # La fenêtre courante finit à 12:05 (début 11:05) : c'est elle qui porte l'heure écoulée.
    rows = df(spark_streaming, [
        ("1", 7, D(2025, 7, 1, 11, 5), D(2025, 7, 1, 12, 5), 120.0, None, None, 120),
        ("1", 7, D(2025, 7, 1, 12, 0), D(2025, 7, 1, 13, 0), 3.0, None, None, 3),
        ("4", 7, D(2025, 7, 1, 11, 5), D(2025, 7, 1, 12, 5), 120.0, 100.0, 20.0, 120),
        ("4", 7, D(2025, 7, 1, 12, 0), D(2025, 7, 1, 13, 0), 3.0, 100.0, -97.0, 3),
    ])
    out = sinks.to_cassandra_demand(rows).collect()
    assert len(out) == 1
    r = out[0]
    assert (r.zone_id, r.window_end, r.trips_60m, r.hist_ref, r.deviation_pct) == (7, D(2025, 7, 1, 12, 5), 120, 100.0, 20.0)
    assert r.max_ingest_ts == ING and r.written_at == MAJ


def test_demand_without_reference_gives_null_deviation(spark_streaming):
    rows = df(spark_streaming, [("1", 9, D(2025, 7, 1, 11, 5), D(2025, 7, 1, 12, 5), 40.0, None, None, 40),
                                ("1", 9, D(2025, 7, 1, 12, 0), D(2025, 7, 1, 13, 0), 1.0, None, None, 1)])
    r = sinks.to_cassandra_demand(rows).first()
    assert r.trips_60m == 40 and r.hist_ref is None and r.deviation_pct is None


def test_duration_in_minutes_with_and_without_ind5(spark_streaming):
    # Fenêtres 15 min / pas 5 min. Plus récente ouverte : début 12:05 ; courante : 11:55 -> 12:10.
    w = (D(2025, 7, 1, 11, 55), D(2025, 7, 1, 12, 10))
    rows = df(spark_streaming, [
        ("3", 1, D(2025, 7, 1, 12, 5), D(2025, 7, 1, 12, 20), 30.0, None, None, 1),   # future, presque vide
        ("3", 1, *w, 600.0, None, None, 12),            # 10 min, 12 courses, avec indicateur 5
        ("5", 1, *w, 600.0, 480.0, 25.0, 12),           # médiane 8 min, +25 %
        ("3", 2, *w, 300.0, None, None, 4),             # < 10 courses : pas d'indicateur 5
    ])
    out = {r.zone_id: r for r in sinks.to_cassandra_duration(rows).collect()}
    assert (out[1].avg_duration_min, out[1].hist_median_min, out[1].deviation_pct, out[1].trips_15m) == (10.0, 8.0, 25.0, 12)
    assert out[2].avg_duration_min == 5.0 and out[2].hist_median_min is None and out[2].deviation_pct is None


def test_network_skips_future_windows_and_heartbeat(spark_streaming):
    # fenêtres 5 min / pas 1 min ; plus récente ouverte : début 12:10. Courante : fin 12:11.
    rows = df(spark_streaming, [
        ("2", None, D(2025, 7, 1, 12, 5), D(2025, 7, 1, 12, 10), 80.0, None, None, 400),
        ("2", None, D(2025, 7, 1, 12, 6), D(2025, 7, 1, 12, 11), 82.0, None, None, 410),
        ("2", None, D(2025, 7, 1, 12, 10), D(2025, 7, 1, 12, 15), 2.0, None, None, 10),   # future, partielle
    ])
    net = sinks.to_cassandra_network(rows)
    got = sorted((r.window_end, r.trips_per_min, r.scope) for r in net.collect())
    assert got == [(D(2025, 7, 1, 12, 10), 80.0, "nyc"), (D(2025, 7, 1, 12, 11), 82.0, "nyc")]
    hb = sinks.to_cassandra_heartbeat(net).first()
    assert (hb.job_name, hb.last_window_end, hb.rows_written, hb.written_at) == \
        (C.HEARTBEAT_JOB, D(2025, 7, 1, 12, 11), 2, MAJ)


def test_columns_match_cassandra_schema(spark_streaming):
    import re, pathlib
    ddl = (pathlib.Path(__file__).resolve().parents[1] / "serving/cassandra/schema.cql").read_text()

    def cols(table):
        body = re.search(rf"CREATE TABLE IF NOT EXISTS {table} \((.*?)\n\)", ddl, re.S).group(1)
        return {m.group(1) for m in re.finditer(r"^\s{2}(\w+)\s+\w+", body, re.M)}

    s = spark_streaming
    w = (D(2025, 7, 1, 11, 5), D(2025, 7, 1, 12, 5))
    ind = df(s, [("1", 1, *w, 5.0, None, None, 5), ("1", 1, D(2025, 7, 1, 12, 0), D(2025, 7, 1, 13, 0), 1.0, None, None, 1),
                 ("3", 1, D(2025, 7, 1, 11, 55), D(2025, 7, 1, 12, 10), 60.0, None, None, 5),
                 ("3", 1, D(2025, 7, 1, 12, 5), D(2025, 7, 1, 12, 20), 60.0, None, None, 1),
                 ("2", None, D(2025, 7, 1, 12, 6), D(2025, 7, 1, 12, 11), 9.0, None, None, 9)])
    net = sinks.to_cassandra_network(ind)
    assert set(sinks.to_cassandra_demand(ind).columns) <= cols("demand_zone_current")
    assert set(sinks.to_cassandra_duration(ind).columns) <= cols("duration_zone_current")
    assert set(net.columns) <= cols("network_rate")
    assert set(sinks.to_cassandra_heartbeat(net).columns) <= cols("pipeline_heartbeat")
