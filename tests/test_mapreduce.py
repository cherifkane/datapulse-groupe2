"""Le mapper/reducer Hadoop Streaming doit donner EXACTEMENT le résultat de Spark.

On simule Hadoop localement : mapper | sort | reducer (c'est ce que fait le shuffle).
"""
import subprocess
import sys
from datetime import datetime, timedelta

from conftest import REPO
from pyspark.sql import functions as F
from transforms import iso_dow

MR = REPO / "mapreduce"


def _run(script, stdin):
    return subprocess.run([sys.executable, str(MR / script)], input=stdin, capture_output=True, text=True, check=True)


def test_mapreduce_egal_spark(spark):
    t0 = datetime(2025, 3, 1, 0, 0, 0)
    stamps = [t0 + timedelta(minutes=37 * i) for i in range(400)]  # plusieurs jours / heures
    lines = [f"{100 + i % 7},{t:%Y-%m-%d %H:%M:%S},600,1.5" for i, t in enumerate(stamps)]

    mapped = _run("mapper.py", "\n".join(lines) + "\n").stdout
    shuffled = "".join(sorted(mapped.splitlines(keepends=True)))
    reduced = _run("reducer.py", shuffled).stdout
    mr = dict(l.split("\t") for l in reduced.strip().splitlines())

    df = spark.createDataFrame([(t,) for t in stamps], "pickup_ts TIMESTAMP")
    rows = df.groupBy(iso_dow(F.col("pickup_ts")).alias("d"), F.hour("pickup_ts").alias("h")).count().collect()
    sp = {"%d-%02d" % (r["d"], r["h"]): str(r["count"]) for r in rows}

    assert mr == sp
    assert sum(int(v) for v in mr.values()) == 400


def test_mapper_ignore_les_lignes_mal_formees():
    out = _run("mapper.py", "1,2025-03-05 08:10:00,900,2.5\nligne cassée\n1,pas-une-date,1,1\n")
    assert out.stdout.strip() == "3-08\t1"
    assert "lignes_ignorees" in out.stderr
