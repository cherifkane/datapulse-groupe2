"""Logique pure du DAG d'ingestion (sans Airflow) : facile à tester avec pytest."""
from __future__ import annotations

import json
from pathlib import Path

from download_tlc import BATCH_MONTHS

BRONZE_TRIPS = "/datalake/bronze/yellow_trips"


def resolve_month(ds: str, month_param: str | None) -> str | None:
    """Mois TLC à traiter : le paramètre `month` s'il est donné, sinon le mois de la date `ds`.

    Retourne None si ce mois est hors du périmètre batch (janvier à juin 2025) : le DAG
    quotidien ne fait alors rien, car la TLC n'a pas de fichier pour ce mois.
    """
    month = month_param or ds[:7]
    return month if month in BATCH_MONTHS else None


def partition_path(month: str) -> str:
    return f"{BRONZE_TRIPS}/date={month}-01"


def is_loaded(hdfs, month: str) -> bool:
    """Vrai si le fichier du mois est déjà dans HDFS (présent et non vide)."""
    return hdfs.ls(partition_path(month)).get(f"yellow_tripdata_{month}.parquet", 0) > 0


def verify_loaded(hdfs, month: str, manifest: Path) -> dict:
    """Contrôle : la taille dans HDFS égale celle du fichier téléchargé (manifeste)."""
    name = f"yellow_tripdata_{month}.parquet"
    entries = {f["file"]: f for f in json.loads(manifest.read_text(encoding="utf-8"))["files"]}
    if name not in entries:
        raise RuntimeError(f"{name} absent du manifeste {manifest}")
    expected = entries[name]["bytes"]
    got = hdfs.ls(partition_path(month)).get(name)
    if got != expected:
        raise RuntimeError(f"{name} : taille HDFS {got} différente de la taille locale {expected}")
    return {"file": name, "bytes": got, "rows": entries[name]["rows"]}
