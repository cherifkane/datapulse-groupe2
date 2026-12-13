#!/usr/bin/env python3
"""Profilage des données TLC (livrable D2-3) -> docs/data_profile.md.

Lit les Parquet mensuels de data/raw/ et mesure, par mois :
volume, schéma, valeurs manquantes (statistiques Parquet), durées nulles ou
négatives, dates hors du mois, montants négatifs, zones inconnues, doublons.
Le résultat est le document remis à Mouslimatou pour ses règles silver.

    python ingestion/profile_tlc.py
    python ingestion/profile_tlc.py --raw data/raw --out docs/data_profile.md
"""
from __future__ import annotations

import argparse
import csv
import re
import sys
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

FILE_RE = re.compile(r"yellow_tripdata_(\d{4})-(\d{2})\.parquet$")
KEYS = ["vendorid", "tpep_pickup_datetime", "tpep_dropoff_datetime",
        "pulocationid", "dolocationid", "total_amount"]
SHORT_S, LONG_S = 60, 6 * 3600          # seuils de durée (secondes)
MAX_DIST = 100.0                        # miles


def pct(n: int, total: int) -> str:
    return f"{100 * n / total:.2f} %".replace(".", ",") if total else "–"


def fmt(n: int) -> str:
    return f"{n:,}".replace(",", " ")


def load_zone_ids(path: Path) -> set[int]:
    with path.open(encoding="utf-8") as f:
        return {int(r["LocationID"]) for r in csv.DictReader(f)}


def month_bounds(year: int, month: int) -> tuple[datetime, datetime]:
    start = datetime(year, month, 1)
    end = datetime(year + (month == 12), month % 12 + 1, 1)
    return start, end


def count(mask: pa.ChunkedArray | pa.Array) -> int:
    """Nombre de True, les valeurs nulles comptant pour False."""
    return int(pc.sum(pc.cast(pc.fill_null(mask, False), "int64")).as_py() or 0)


def null_counts(pf: pq.ParquetFile) -> dict[str, int | None]:
    """Valeurs manquantes par colonne, via les statistiques Parquet (sans tout lire)."""
    md, out = pf.metadata, {}
    for c in range(md.num_columns):
        name, total, ok = md.schema.column(c).name, 0, True
        for g in range(md.num_row_groups):
            st = md.row_group(g).column(c).statistics
            if st is None or not st.has_null_count:
                ok = False
                break
            total += st.null_count
        out[name] = total if ok else None
    return out


def profile_month(path: Path, year: int, month: int, zones: set[int]) -> dict:
    pf = pq.ParquetFile(path)
    schema = {f.name: str(f.type) for f in pf.schema_arrow}
    low = {n.lower(): n for n in schema}
    rows = pf.metadata.num_rows
    res: dict = {"rows": rows, "mb": path.stat().st_size / 1e6, "schema": schema,
                 "nulls": null_counts(pf), "anomalies": {}}

    need = [low[k] for k in (*KEYS, "trip_distance", "fare_amount", "passenger_count") if k in low]
    t = pq.read_table(path, columns=list(dict.fromkeys(need)))
    col = lambda k: t[low[k]] if k in low else None  # noqa: E731

    pick, drop = col("tpep_pickup_datetime"), col("tpep_dropoff_datetime")
    an: dict[str, int] = {}
    if pick is not None and drop is not None:
        res["min_pickup"], res["max_pickup"] = pc.min(pick).as_py(), pc.max(pick).as_py()
        dur = pc.seconds_between(pick, drop)
        start, end = month_bounds(year, month)
        s, e = pa.scalar(start, type=pick.type), pa.scalar(end, type=pick.type)
        an["durée négative (dépose avant prise en charge)"] = count(pc.less(dur, 0))
        an["durée nulle"] = count(pc.equal(dur, 0))
        an[f"durée de 1 à {SHORT_S - 1} s"] = count(pc.and_(pc.greater(dur, 0), pc.less(dur, SHORT_S)))
        an[f"durée de plus de {LONG_S // 3600} h"] = count(pc.greater(dur, LONG_S))
        an["prise en charge hors du mois du fichier"] = count(
            pc.or_(pc.less(pick, s), pc.greater_equal(pick, e)))
    for k, label in (("fare_amount", "tarif (fare_amount) négatif"),
                     ("total_amount", "montant total négatif")):
        if col(k) is not None:
            an[label] = count(pc.less(col(k), 0))
    if col("trip_distance") is not None:
        an["distance nulle ou négative"] = count(pc.less_equal(col("trip_distance"), 0))
        an[f"distance de plus de {int(MAX_DIST)} miles"] = count(pc.greater(col("trip_distance"), MAX_DIST))
    zset = pa.array(sorted(zones), type=pa.int64())
    for k, label in (("pulocationid", "zone de départ"), ("dolocationid", "zone d'arrivée")):
        if col(k) is not None:
            z = pc.cast(col(k), "int64")
            an[f"{label} absente de la table des zones"] = count(
                pc.invert(pc.fill_null(pc.is_in(z, value_set=zset), False)))
            an[f"{label} 264 ou 265 (Unknown / N/A)"] = count(pc.is_in(z, value_set=pa.array([264, 265])))
    keys = [low[k] for k in KEYS if k in low]
    if len(keys) >= 4:
        distinct = t.select(keys).group_by(keys).aggregate([]).num_rows
        an["doublons exacts (sur 6 colonnes clés)"] = rows - distinct
    res["anomalies"] = an
    return res


def render(results: dict[str, dict], zones_n: int) -> str:
    months = sorted(results)
    L: list[str] = ["# Profilage des données Yellow Taxi (D2-3)", "",
                    f"Fichiers analysés : {len(months)} mois ({months[0]} à {months[-1]}) ; "
                    f"table des zones : {zones_n} lignes. Généré par `ingestion/profile_tlc.py`.", ""]
    L += ["## 1. Volumes", "", "| Mois | Lignes | Taille (Mo) | Première prise en charge | Dernière prise en charge |",
          "|---|---:|---:|---|---|"]
    for m in months:
        r = results[m]
        L.append(f"| {m} | {fmt(r['rows'])} | {r['mb']:.1f} | {r.get('min_pickup', '–')} | {r.get('max_pickup', '–')} |")
    L.append(f"| **Total** | **{fmt(sum(r['rows'] for r in results.values()))}** | "
             f"**{sum(r['mb'] for r in results.values()):.1f}** | | |")

    L += ["", "## 2. Schéma", ""]
    all_cols: dict[str, set[str]] = {}
    for m in months:
        for c in results[m]["schema"]:
            all_cols.setdefault(c, set()).add(m)
    partial = {c: ms for c, ms in all_cols.items() if len(ms) < len(months)}
    types: dict[str, set[str]] = {}
    for m in months:
        for c, t in results[m]["schema"].items():
            types.setdefault(c, set()).add(t)
    mixed = {c: ts for c, ts in types.items() if len(ts) > 1}
    by_lower: dict[str, set[str]] = {}
    for c in all_cols:
        by_lower.setdefault(c.lower(), set()).add(c)
    case = {k: v for k, v in by_lower.items() if len(v) > 1}
    first = results[months[0]]["schema"]
    L += [f"Colonnes du premier mois : {', '.join(f'`{c}` ({t})' for c, t in first.items())}.", ""]
    L.append("- Colonnes absentes de certains mois : " + (
        "; ".join(f"`{c}` (présente en {', '.join(sorted(ms))})" for c, ms in partial.items()) if partial else "aucune."))
    L.append("- Colonnes dont le type change : " + (
        "; ".join(f"`{c}` : {', '.join(sorted(ts))}" for c, ts in mixed.items()) if mixed else "aucune."))
    L.append("- Même colonne écrite avec une casse différente : " + (
        "; ".join(" / ".join(f"`{x}`" for x in sorted(v)) for v in case.values()) if case else "aucune."))
    L.append("  → à normaliser en minuscules dès la zone silver.")

    L += ["", "## 3. Valeurs manquantes (colonnes concernées uniquement)", "",
          "| Colonne | " + " | ".join(months) + " |", "|---|" + "---:|" * len(months)]
    cols = sorted({c for m in months for c, n in results[m]["nulls"].items() if n})
    for c in cols:
        cells = []
        for m in months:
            n = results[m]["nulls"].get(c)
            cells.append("–" if c not in results[m]["nulls"] else "n/d" if n is None else pct(n, results[m]["rows"]))
        L.append(f"| `{c}` | " + " | ".join(cells) + " |")
    if not cols:
        L.append("| _aucune colonne avec valeur manquante_ |" + " |" * len(months))

    L += ["", "## 4. Anomalies (lignes concernées, par mois)", "",
          "| Anomalie | " + " | ".join(months) + " | Total |", "|---|" + "---:|" * (len(months) + 1)]
    labels = list(dict.fromkeys(a for m in months for a in results[m]["anomalies"]))
    total_rows = sum(r["rows"] for r in results.values())
    for a in labels:
        vals = [results[m]["anomalies"].get(a, 0) for m in months]
        L.append(f"| {a} | " + " | ".join(fmt(v) for v in vals) + f" | **{fmt(sum(vals))}** ({pct(sum(vals), total_rows)}) |")

    L += ["", "## 5. Règles silver proposées", "",
          "Ordre conseillé pour la quarantaine (une ligne rejetée reçoit le premier motif qui la touche) :", ""]
    for i, a in enumerate(("doublons exacts (sur 6 colonnes clés)", "prise en charge hors du mois du fichier",
                           "durée négative (dépose avant prise en charge)", "durée nulle",
                           f"durée de 1 à {SHORT_S - 1} s", f"durée de plus de {LONG_S // 3600} h",
                           "montant total négatif", "distance nulle ou négative",
                           "zone de départ absente de la table des zones",
                           "zone d'arrivée absente de la table des zones"), 1):
        if a in labels:
            n = sum(results[m]["anomalies"].get(a, 0) for m in months)
            L.append(f"{i}. {a} : {fmt(n)} lignes ({pct(n, total_rows)}).")
    L += ["", "Les seuils (60 s, 6 h, 100 miles) sont des propositions à valider avec Mouslimatou.", ""]
    return "\n".join(L)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--raw", default="data/raw")
    p.add_argument("--out", default="docs/data_profile.md")
    p.add_argument("--exclude-replay", action="store_true", default=True,
                   help="ignore juillet 2025 (rejeu) : activé par défaut")
    p.add_argument("--include-replay", dest="exclude_replay", action="store_false")
    args = p.parse_args(argv)

    raw = Path(args.raw)
    zones_file = raw / "taxi_zone_lookup.csv"
    if not zones_file.exists():
        print(f"ERREUR : {zones_file} introuvable (lancez download_tlc.py)", file=sys.stderr)
        return 1
    zones = load_zone_ids(zones_file)

    results: dict[str, dict] = {}
    for f in sorted(raw.glob("yellow_tripdata_*.parquet")):
        m = FILE_RE.search(f.name)
        if not m:
            continue
        year, month = int(m[1]), int(m[2])
        if args.exclude_replay and (year, month) == (2025, 7):
            continue
        print(f"Profilage de {f.name} ...")
        results[f"{year}-{month:02d}"] = profile_month(f, year, month, zones)
    if not results:
        print("ERREUR : aucun fichier Parquet à profiler", file=sys.stderr)
        return 1

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(render(results, len(zones)), encoding="utf-8")
    print(f"Écrit : {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
