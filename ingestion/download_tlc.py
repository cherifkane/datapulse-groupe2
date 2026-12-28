#!/usr/bin/env python3
"""Téléchargement automatisé des données NYC TLC (livrable D2-1).

- Yellow Taxi : un fichier Parquet par mois (batch : 2025-01 à 2025-06 ;
  rejeu Kafka : 2025-07).
- Taxi Zone Lookup : un CSV de 265 lignes.

Le script est idempotent : un fichier déjà présent et lisible est ignoré
(sauf --force). Chaque téléchargement passe par un fichier .part, renommé
seulement après vérification (non vide, lisible comme Parquet, avec des lignes).
Un manifeste JSON (taille, lignes, sha256) alimente le chapitre « Données ».

Exemples :
    python ingestion/download_tlc.py                      # batch + zones
    python ingestion/download_tlc.py --with-replay        # + juillet 2025
    python ingestion/download_tlc.py --months 2025-03 --force
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq

# À confirmer sur le site de la TLC (étape J1 « explorer la source »).
BASE_URL = "https://d37ci6vzurychx.cloudfront.net"
TRIP_PATH = "trip-data/yellow_tripdata_{month}.parquet"
ZONES_PATH = "misc/taxi_zone_lookup.csv"

BATCH_MONTHS = [f"2025-{m:02d}" for m in range(1, 7)]
REPLAY_MONTH = "2025-07"


def sha256_of(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def check_parquet(path: Path) -> int:
    """Retourne le nombre de lignes ; lève une erreur si le fichier est invalide."""
    if not path.exists() or path.stat().st_size == 0:
        raise ValueError(f"fichier absent ou vide : {path}")
    rows = pq.ParquetFile(path).metadata.num_rows
    if rows <= 0:
        raise ValueError(f"Parquet sans ligne : {path}")
    return rows


def check_zones(path: Path) -> int:
    if not path.exists() or path.stat().st_size == 0:
        raise ValueError(f"fichier absent ou vide : {path}")
    with path.open(encoding="utf-8") as f:
        rows = sum(1 for _ in f) - 1  # moins l'en-tête
    if rows < 1:
        raise ValueError(f"CSV sans ligne : {path}")
    return rows


def fetch(url: str, dest: Path, retries: int, timeout: int) -> None:
    """Télécharge vers dest.part avec reprises (attente croissante)."""
    part = dest.with_suffix(dest.suffix + ".part")
    last_error: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            with urllib.request.urlopen(url, timeout=timeout) as resp, part.open("wb") as out:
                while chunk := resp.read(1024 * 1024):
                    out.write(chunk)
            part.replace(dest)
            return
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last_error = exc
            print(f"  tentative {attempt}/{retries} échouée : {exc}", file=sys.stderr)
            if attempt < retries:
                time.sleep(2 * attempt)
    part.unlink(missing_ok=True)
    raise RuntimeError(f"échec du téléchargement de {url} : {last_error}")


def ensure(url: str, dest: Path, checker, force: bool, retries: int, timeout: int) -> dict:
    """Garantit que dest existe et est valide ; retourne son entrée de manifeste."""
    status = "déjà présent"
    if not force and dest.exists():
        try:
            rows = checker(dest)
        except Exception:
            rows = None  # fichier corrompu : on le retélécharge
        if rows is not None:
            return entry(dest, rows, url, status)
    status = "téléchargé"
    print(f"Téléchargement : {url}")
    fetch(url, dest, retries, timeout)
    rows = checker(dest)  # lève une erreur si le fichier reçu est invalide
    return entry(dest, rows, url, status)


def entry(path: Path, rows: int, url: str, status: str) -> dict:
    return {
        "file": path.name,
        "url": url,
        "status": status,
        "bytes": path.stat().st_size,
        "rows": rows,
        "sha256": sha256_of(path),
    }


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--months", nargs="+", default=BATCH_MONTHS, help="mois AAAA-MM (défaut : janvier à juin 2025)")
    p.add_argument("--with-replay", action="store_true", help=f"ajoute aussi {REPLAY_MONTH} (rejeu Kafka)")
    p.add_argument("--dest", default="data/raw", help="dossier local (ignoré par Git)")
    p.add_argument("--base-url", default=BASE_URL)
    p.add_argument("--force", action="store_true", help="retélécharge même si le fichier est valide")
    p.add_argument("--retries", type=int, default=4)
    p.add_argument("--timeout", type=int, default=120)
    args = p.parse_args(argv)

    months = list(args.months)
    if args.with_replay and REPLAY_MONTH not in months:
        months.append(REPLAY_MONTH)

    dest = Path(args.dest)
    dest.mkdir(parents=True, exist_ok=True)
    base = args.base_url.rstrip("/")

    manifest = {"generated_at": datetime.now(timezone.utc).isoformat(), "files": []}
    try:
        for month in months:
            url = f"{base}/{TRIP_PATH.format(month=month)}"
            e = ensure(url, dest / f"yellow_tripdata_{month}.parquet", check_parquet, args.force, args.retries, args.timeout)
            print(f"  {e['file']} : {e['rows']:,} lignes, {e['bytes'] / 1e6:.1f} Mo ({e['status']})")
            manifest["files"].append(e)
        e = ensure(f"{base}/{ZONES_PATH}", dest / "taxi_zone_lookup.csv", check_zones, args.force, args.retries, args.timeout)
        print(f"  {e['file']} : {e['rows']} lignes ({e['status']})")
        manifest["files"].append(e)
    except (RuntimeError, ValueError) as exc:
        print(f"ERREUR : {exc}", file=sys.stderr)
        return 1

    (dest / "manifest.json").write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")
    total_rows = sum(f["rows"] for f in manifest["files"] if f["file"].endswith(".parquet") and "2025-07" not in f["file"])
    total_mb = sum(f["bytes"] for f in manifest["files"]) / 1e6
    print(f"Terminé : {len(manifest['files'])} fichiers, {total_mb:.0f} Mo, {total_rows:,} courses (batch).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
