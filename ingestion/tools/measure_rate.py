#!/usr/bin/env python3
"""
measure_rate.py - Mesure du débit du producteur à partir de ses journaux (G3-1).

    docker logs producer > producer.log
    python measure_rate.py producer.log [--min-rate 10] [--window-min 10]

Lit les lignes "[RATE] rate_10s=..." (une toutes les 10 s) et calcule :
  - débit moyen / minimal / maximal sur toute la période ;
  - le débit moyen sur chaque fenêtre glissante de --window-min minutes ;
  - si le seuil de l'énoncé (10 événements/s) est tenu en continu.
Sortie en Markdown, à coller dans docs/mesures/debit_producteur.md.
"""
import argparse
import re
import statistics
import sys

LINE = re.compile(r"^(?P<ts>\d{4}-\d\d-\d\d \d\d:\d\d:\d\d)[,.\d]* .*\[RATE\] rate_10s=(?P<rate>[\d.]+) ev/s .*?sim_time=(?P<sim>\S+) loop=(?P<loop>\d+)")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("logfile")
    ap.add_argument("--min-rate", type=float, default=10.0)
    ap.add_argument("--window-min", type=int, default=10)
    ap.add_argument("--skip-first", type=int, default=3, help="ignore les N premières mesures (démarrage)")
    a = ap.parse_args()
    pts = []
    for line in open(a.logfile, encoding="utf-8", errors="replace"):
        m = LINE.search(line)
        if m:
            pts.append((m["ts"], float(m["rate"]), m["sim"], int(m["loop"])))
    pts = pts[a.skip_first:]
    if len(pts) < 6:
        sys.exit("pas assez de lignes [RATE] dans le journal")
    rates = [p[1] for p in pts]
    n = a.window_min * 6                                # une mesure toutes les 10 s
    wins = [statistics.mean(rates[i:i + n]) for i in range(0, max(1, len(rates) - n + 1))]
    ok = min(wins) >= a.min_rate
    print(f"| Mesure | Valeur |\n|---|---|")
    print(f"| Période | {pts[0][0]} -> {pts[-1][0]} ({len(pts) * 10 / 60:.0f} min, {len(pts)} mesures) |")
    print(f"| Temps simulé couvert | {pts[0][2]} -> {pts[-1][2]} (boucles {pts[0][3]} à {pts[-1][3]}) |")
    print(f"| Débit moyen | {statistics.mean(rates):.1f} événements/s |")
    print(f"| Débit min / max (10 s) | {min(rates):.1f} / {max(rates):.1f} |")
    print(f"| Débit moyen minimal sur {a.window_min} min glissantes | {min(wins):.1f} |")
    print(f"| Seuil de {a.min_rate:g} ev/s tenu en continu | {'OUI' if ok else 'NON'} |")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
