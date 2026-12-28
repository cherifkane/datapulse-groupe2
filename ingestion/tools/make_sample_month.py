#!/usr/bin/env python3
"""
make_sample_month.py - Fabrique un FAUX mois Yellow Taxi (même schéma que la TLC).

Sert uniquement à développer et tester sans attendre le vrai fichier de juillet 2025
(tests pytest, essais locaux, mesure de mémoire du producteur). Les chiffres obtenus
avec ce fichier ne doivent JAMAIS figurer dans le rapport : les mesures officielles se
font avec le vrai fichier.

    python make_sample_month.py out.parquet --trips 3300000    # taille d'un vrai mois
    python make_sample_month.py out.parquet --trips 20000      # petit jeu pour les tests

Le jeu contient volontairement quelques anomalies (valeurs nulles, durées négatives,
zones 264/265, dates hors du mois, durées de plusieurs heures) pour exercer le nettoyage.
"""
from __future__ import annotations

import argparse

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

# profil horaire (poids relatifs, 0 h .. 23 h) et jour de semaine (lundi .. dimanche)
_HOUR_W = np.array([2.6, 1.7, 1.1, 0.8, 0.7, 1.0, 2.2, 3.8, 4.6, 4.5, 4.3, 4.5,
                    4.8, 4.9, 5.3, 5.5, 5.3, 6.3, 7.4, 7.2, 6.4, 6.2, 5.3, 4.0])
_DOW_W = np.array([0.95, 1.0, 1.05, 1.1, 1.1, 1.0, 0.85])


def make(n_trips: int, year: int = 2025, month: int = 7, seed: int = 42) -> pa.Table:
    rng = np.random.default_rng(seed)
    start = np.datetime64(f"{year}-{month:02d}-01", "s")
    n_days = int((np.datetime64(f"{year}-{month + 1:02d}-01", "D") - np.datetime64(f"{year}-{month:02d}-01", "D")).astype(int))
    days = start.astype("datetime64[D]") + np.arange(n_days)
    dow = (days.astype("datetime64[D]").astype(int) + 3) % 7          # 1970-01-01 = jeudi
    w = (_HOUR_W[None, :] * _DOW_W[dow][:, None]).ravel()
    slot = rng.choice(w.size, size=n_trips, p=w / w.sum())
    secs = slot // 24 * 86400 + slot % 24 * 3600 + rng.integers(0, 3600, n_trips)
    pu_ts = start + secs.astype("timedelta64[s]")

    dur = np.clip(rng.lognormal(6.6, 0.7, n_trips), 30, 7200).astype(np.int64)   # médiane ~12 min
    do_ts = pu_ts + dur.astype("timedelta64[s]")

    # zones : quelques zones très demandées (aéroports, Midtown), longue traîne
    zipf = rng.zipf(1.35, n_trips * 2)
    zones = np.clip(zipf, 1, 263)
    perm = rng.permutation(263) + 1
    pu, do = perm[zones[:n_trips] - 1], perm[zones[n_trips:] - 1]
    dist = np.round(dur / 60 * rng.uniform(0.15, 0.45, n_trips), 2)
    amt = np.round(3 + dist * 3.2 + rng.exponential(2.0, n_trips), 2)

    # anomalies
    k = max(5, n_trips // 200)
    idx = rng.choice(n_trips, size=6 * k, replace=False)
    do_ts[idx[:k]] = pu_ts[idx[:k]] - np.timedelta64(120, "s")                    # dépose avant la prise en charge
    do_ts[idx[k:2 * k]] = pu_ts[idx[k:2 * k]] + np.timedelta64(11 * 3600, "s")    # 11 h : aberrante mais rejouable
    pu[idx[2 * k:3 * k]] = 264                                                   # zone inconnue
    do[idx[3 * k:4 * k]] = 265
    pu_ts[idx[4 * k:5 * k]] = start - np.timedelta64(3, "D")                      # date hors du mois
    do_ts[idx[4 * k:5 * k]] = pu_ts[idx[4 * k:5 * k]] + np.timedelta64(600, "s")
    amt[idx[5 * k:6 * k]] = -amt[idx[5 * k:6 * k]]                                # montant négatif
    nulls = rng.choice(n_trips, size=k, replace=False)

    pu_arr = pa.array(pu.astype(np.int32))
    do_arr = pa.array(do.astype(np.int32), mask=np.isin(np.arange(n_trips), nulls))
    return pa.table({
        "VendorID": pa.array(rng.integers(1, 3, n_trips).astype(np.int32)),
        "tpep_pickup_datetime": pa.array(pu_ts.astype("datetime64[us]")),
        "tpep_dropoff_datetime": pa.array(do_ts.astype("datetime64[us]")),
        "passenger_count": pa.array(rng.integers(1, 5, n_trips).astype(np.int64)),
        "trip_distance": pa.array(dist),
        "PULocationID": pu_arr,
        "DOLocationID": do_arr,
        "total_amount": pa.array(amt),
    })


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("out")
    ap.add_argument("--trips", type=int, default=20000)
    ap.add_argument("--seed", type=int, default=42)
    a = ap.parse_args()
    t = make(a.trips, seed=a.seed)
    pq.write_table(t, a.out)
    print(f"{a.out} : {t.num_rows:,} courses")
