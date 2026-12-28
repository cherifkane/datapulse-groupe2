#!/usr/bin/env python3
"""
make_fake_refs.py - Crée de FAUSSES tables g2_gold.ref_* pour essayer les indicateurs 4 et 5
avant la livraison des vraies par Mouslimatou (J5). À ne jamais utiliser pour le rapport.

    spark-submit make_fake_refs.py            # écrit dans le catalogue ICEBERG_CATALOG
"""
import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import numpy as np
from pyspark.sql import SparkSession
import contract as C

spark = SparkSession.builder.appName("fake-refs").config("spark.sql.session.timeZone", "UTC").getOrCreate()
rng = np.random.default_rng(1)
hour_w = np.array([2.6, 1.7, 1.1, 0.8, 0.7, 1.0, 2.2, 3.8, 4.6, 4.5, 4.3, 4.5,
                   4.8, 4.9, 5.3, 5.5, 5.3, 6.3, 7.4, 7.2, 6.4, 6.2, 5.3, 4.0])
zone_w = rng.zipf(1.4, 263).clip(1, 400).astype(float)
rows = [(z + 1, d, h, float(zone_w[z] * hour_w[h] * 0.4)) for z in range(263) for d in range(1, 8) for h in range(24)]
d = C.REF_DEMANDE_COLS
spark.createDataFrame(rows, f"{d['zone']} int, {d['jour']} int, {d['heure']} int, {d['moyenne']} double") \
     .writeTo(C.T_REF_DEMANDE).createOrReplace()
u = C.REF_DUREE_COLS
spark.createDataFrame([(z + 1, float(rng.uniform(420, 1100))) for z in range(263)], f"{u['zone']} int, {u['mediane']} double") \
     .writeTo(C.T_REF_DUREE).createOrReplace()
print("fausses références écrites :", C.T_REF_DEMANDE, C.T_REF_DUREE)
