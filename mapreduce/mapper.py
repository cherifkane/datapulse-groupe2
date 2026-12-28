#!/usr/bin/env python3
"""Hadoop Streaming - mapper de l'indicateur de comparaison.

Indicateur : nombre de courses par créneau (jour de semaine ISO x heure),
c'est-à-dire la base de l'indicateur 6 (profil de demande, carte de chaleur).

Entrée (stdin) : CSV SANS en-tête exporté de g2_silver.yellow_trips
    pu_location_id,pickup_ts,duree_s,distance_mi
    ex. 161,2025-03-05 08:10:00,900,2.5
Sortie : `<jour_iso>-<heure>\t1`   ex. `3-08\t1`  (mercredi, 08 h)
"""
import sys
from datetime import date

_dow_cache = {}  # un calcul de jour de semaine par date, pas par ligne


def main():
    for line in sys.stdin:
        parts = line.rstrip("\n").split(",")
        try:
            ts = parts[1]                    # 'AAAA-MM-JJ HH:MM:SS'
            day = ts[:10]
            dow = _dow_cache.get(day)
            if dow is None:
                dow = date(int(day[0:4]), int(day[5:7]), int(day[8:10])).isoweekday()
                _dow_cache[day] = dow
            print("%d-%02d\t1" % (dow, int(ts[11:13])))
        except (IndexError, ValueError):
            # Ligne mal formée : compteur Hadoop, visible dans les logs du job.
            sys.stderr.write("reporter:counter:datapulse,lignes_ignorees,1\n")


if __name__ == "__main__":
    main()
