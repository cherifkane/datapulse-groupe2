#!/usr/bin/env python3
"""Dépôt idempotent des fichiers bruts dans HDFS (livrable D2-2).

Arborescence cible (zone bronze, une partition par jour de données) :
    /datalake/bronze/yellow_trips/date=2025-03-01/yellow_tripdata_2025-03.parquet
    /datalake/bronze/taxi_zones/date=2025-01-01/taxi_zone_lookup.csv

Idempotence : on écrit d'abord dans un dossier temporaire, on vérifie les
tailles, puis on REMPLACE la partition entière. Relancer la même date laisse
donc exactement les mêmes fichiers, sans doublon.

Deux « moteurs » au choix :
  - docker  : depuis votre machine, via `docker compose exec namenode hdfs dfs ...`
  - webhdfs : depuis un conteneur du réseau Docker (Airflow), via http://namenode:9870

    python ingestion/load_to_hdfs.py                      # janvier à juin + zones
    python ingestion/load_to_hdfs.py --months 2025-03     # un seul mois
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path

BATCH_MONTHS = [f"2025-{m:02d}" for m in range(1, 7)]
REPLAY_MONTH = "2025-07"
ROOT = "/datalake/g2/bronze"
# La table des zones est un référentiel unique : une seule partition, réécrite à l'identique
# à chaque exécution (sinon chaque jour créerait une nouvelle copie).
ZONES_DATE = "2025-01-01"


# --------------------------------------------------------------------------- moteurs
class DockerBackend:
    """HDFS via le conteneur namenode (usage manuel depuis la machine du développeur)."""

    def __init__(self, compose_cmd: list[str] | None = None, service: str = "namenode"):
        self.base = (compose_cmd or ["docker", "compose"]) + ["exec", "-T", service, "hdfs", "dfs"]

    def _run(self, *args: str, stdin=None, check: bool = True) -> subprocess.CompletedProcess:
        return subprocess.run([*self.base, *args], stdin=stdin, capture_output=True, text=True, check=check)

    def rm(self, path: str) -> None:
        self._run("-rm", "-r", "-f", "-skipTrash", path)

    def mkdir(self, path: str) -> None:
        self._run("-mkdir", "-p", path)

    def put(self, local: Path, dest: str) -> None:
        with local.open("rb") as f:
            self._run("-put", "-f", "-", dest, stdin=f)

    def mv(self, src: str, dest: str) -> None:
        self._run("-mv", src, dest)

    def ls(self, path: str) -> dict[str, int]:
        r = self._run("-ls", path, check=False)
        return parse_ls(r.stdout) if r.returncode == 0 else {}


def parse_ls(output: str) -> dict[str, int]:
    """Lit la sortie de `hdfs dfs -ls` : {nom_du_fichier: taille}."""
    files: dict[str, int] = {}
    for line in output.splitlines():
        parts = line.split()
        if len(parts) >= 8 and parts[0][0] == "-":  # '-' = fichier, 'd' = dossier
            files[parts[-1].rsplit("/", 1)[-1]] = int(parts[4])
    return files


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):  # on gère la redirection nous-mêmes
        return None


class WebHdfsBackend:
    """HDFS via l'API REST WebHDFS (usage depuis un conteneur du réseau Docker)."""

    def __init__(self, base_url: str = "http://namenode:9870", user: str = "root", timeout: int = 300):
        self.base, self.user, self.timeout = base_url.rstrip("/"), user, timeout
        self.opener = urllib.request.build_opener(_NoRedirect)

    def _url(self, path: str, op: str, **params) -> str:
        q = urllib.parse.urlencode({"op": op, "user.name": self.user, **params})
        return f"{self.base}/webhdfs/v1{urllib.parse.quote(path)}?{q}"

    def _json(self, method: str, path: str, op: str, **params) -> dict:
        req = urllib.request.Request(self._url(path, op, **params), method=method)
        with self.opener.open(req, timeout=self.timeout) as resp:
            return json.loads(resp.read() or b"{}")

    def rm(self, path: str) -> None:
        self._json("DELETE", path, "DELETE", recursive="true")

    def mkdir(self, path: str) -> None:
        self._json("PUT", path, "MKDIRS")

    def put(self, local: Path, dest: str) -> None:
        # Étape 1 : le NameNode répond 307 avec l'adresse du DataNode.
        req = urllib.request.Request(self._url(dest, "CREATE", overwrite="true"), method="PUT")
        try:
            self.opener.open(req, timeout=self.timeout)
            raise RuntimeError("WebHDFS n'a pas redirigé l'écriture vers un DataNode")
        except urllib.error.HTTPError as e:
            if e.code not in (301, 302, 307):
                raise
            location = e.headers["Location"]
        # Étape 2 : on envoie le fichier au DataNode.
        with local.open("rb") as f:
            req = urllib.request.Request(location, data=f, method="PUT", headers={
                "Content-Type": "application/octet-stream", "Content-Length": str(local.stat().st_size)})
            with self.opener.open(req, timeout=self.timeout) as resp:
                if resp.status != 201:
                    raise RuntimeError(f"écriture WebHDFS refusée ({resp.status})")

    def mv(self, src: str, dest: str) -> None:
        if not self._json("PUT", src, "RENAME", destination=dest).get("boolean"):
            raise RuntimeError(f"renommage impossible : {src} -> {dest}")

    def ls(self, path: str) -> dict[str, int]:
        try:
            data = self._json("GET", path, "LISTSTATUS")
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return {}
            raise
        return {s["pathSuffix"]: s["length"] for s in data["FileStatuses"]["FileStatus"] if s["type"] == "FILE"}


# --------------------------------------------------------------------------- logique
def replace_partition(hdfs, source: str, day: str, files: list[Path], root: str = ROOT) -> dict[str, int]:
    """Remplace /root/source/date=day/ par exactement `files`. Retourne {nom: taille}."""
    final = f"{root}/{source}/date={day}"
    tmp = f"{root}/_tmp/{source}-{day}-{uuid.uuid4().hex[:8]}"
    expected = {f.name: f.stat().st_size for f in files}
    try:
        hdfs.mkdir(tmp)
        for f in files:
            hdfs.put(f, f"{tmp}/{f.name}")
        got = hdfs.ls(tmp)
        if got != expected:
            raise RuntimeError(f"vérification échouée dans {tmp} : attendu {expected}, obtenu {got}")
        hdfs.rm(final)
        hdfs.mkdir(f"{root}/{source}")
        hdfs.mv(tmp, final)
    finally:
        hdfs.rm(tmp)  # sans effet si le renommage a réussi
    result = hdfs.ls(final)
    if result != expected:
        raise RuntimeError(f"vérification finale échouée dans {final} : attendu {expected}, obtenu {result}")
    return result


def make_backend(name: str, webhdfs_url: str):
    return WebHdfsBackend(webhdfs_url) if name == "webhdfs" else DockerBackend()


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--raw", default="data/raw", help="dossier des fichiers téléchargés")
    p.add_argument("--months", nargs="+", default=BATCH_MONTHS, help="mois AAAA-MM à déposer")
    p.add_argument("--no-zones", action="store_true", help="ne dépose pas la table des zones")
    p.add_argument("--zones-date", default=ZONES_DATE, help="partition date= de la table des zones (fixe)")
    p.add_argument("--backend", choices=["docker", "webhdfs"], default=os.getenv("HDFS_BACKEND", "docker"))
    p.add_argument("--webhdfs-url", default=os.getenv("WEBHDFS_URL", "http://namenode:9870"))
    p.add_argument("--root", default=ROOT)
    args = p.parse_args(argv)

    if REPLAY_MONTH in args.months:
        print(f"ERREUR : {REPLAY_MONTH} est réservé au rejeu Kafka, il ne va pas dans le bronze batch.", file=sys.stderr)
        return 1
    raw = Path(args.raw)
    hdfs = make_backend(args.backend, args.webhdfs_url)

    try:
        for month in args.months:
            f = raw / f"yellow_tripdata_{month}.parquet"
            if not f.exists():
                print(f"ERREUR : {f} introuvable (lancez download_tlc.py)", file=sys.stderr)
                return 1
            res = replace_partition(hdfs, "yellow_trips", f"{month}-01", [f], args.root)
            print(f"OK yellow_trips/date={month}-01 : {res}")
        if not args.no_zones:
            z = raw / "taxi_zone_lookup.csv"
            if not z.exists():
                print(f"ERREUR : {z} introuvable", file=sys.stderr)
                return 1
            res = replace_partition(hdfs, "taxi_zones", args.zones_date, [z], args.root)
            print(f"OK taxi_zones/date={args.zones_date} : {res}")
    except (RuntimeError, subprocess.CalledProcessError, urllib.error.URLError, OSError) as exc:
        detail = getattr(exc, "stderr", "") or ""
        print(f"ERREUR : {exc} {detail}".strip(), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
