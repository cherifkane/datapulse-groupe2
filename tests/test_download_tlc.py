"""Tests de ingestion/download_tlc.py avec un serveur HTTP local (aucun accès Internet)."""
import functools
import http.server
import json
import sys
import threading
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingestion"))
import download_tlc as d  # noqa: E402


@pytest.fixture()
def server(tmp_path):
    """Sert un faux miroir TLC : 2 mois Parquet + un CSV de zones."""
    root = tmp_path / "site"
    (root / "trip-data").mkdir(parents=True)
    (root / "misc").mkdir()
    for month in ("2025-01", "2025-02"):
        pq.write_table(pa.table({"PULocationID": [1, 2, 3], "fare_amount": [5.0, 7.5, 9.0]}),
                       root / "trip-data" / f"yellow_tripdata_{month}.parquet")
    (root / "misc" / "taxi_zone_lookup.csv").write_text(
        "LocationID,Borough,Zone,service_zone\n1,EWR,Newark Airport,EWR\n2,Queens,Jamaica Bay,Boro Zone\n",
        encoding="utf-8")
    handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=str(root))
    handler.log_message = lambda *a, **k: None
    httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{httpd.server_address[1]}", root
    httpd.shutdown()


def run(base, dest, *extra):
    return d.main(["--months", "2025-01", "2025-02", "--base-url", base, "--dest", str(dest),
                   "--retries", "1", "--timeout", "5", *extra])


def test_telechargement_et_manifeste(server, tmp_path):
    base, _ = server
    dest = tmp_path / "raw"
    assert run(base, dest) == 0
    manifest = json.loads((dest / "manifest.json").read_text(encoding="utf-8"))
    assert [f["file"] for f in manifest["files"]] == [
        "yellow_tripdata_2025-01.parquet", "yellow_tripdata_2025-02.parquet", "taxi_zone_lookup.csv"]
    assert manifest["files"][0]["rows"] == 3 and manifest["files"][2]["rows"] == 2


def test_idempotence_deuxieme_execution_ne_retelecharge_pas(server, tmp_path):
    base, _ = server
    dest = tmp_path / "raw"
    run(base, dest)
    before = (dest / "yellow_tripdata_2025-01.parquet").stat().st_mtime_ns
    run(base, dest)
    after = (dest / "yellow_tripdata_2025-01.parquet").stat().st_mtime_ns
    assert before == after
    statuses = {f["status"] for f in json.loads((dest / "manifest.json").read_text())["files"]}
    assert statuses == {"déjà présent"}


def test_fichier_corrompu_est_retelecharge(server, tmp_path):
    base, _ = server
    dest = tmp_path / "raw"
    run(base, dest)
    (dest / "yellow_tripdata_2025-01.parquet").write_bytes(b"pas du parquet")
    assert run(base, dest) == 0
    assert d.check_parquet(dest / "yellow_tripdata_2025-01.parquet") == 3


def test_mois_introuvable_retourne_une_erreur(server, tmp_path):
    base, _ = server
    code = d.main(["--months", "2099-01", "--base-url", base, "--dest", str(tmp_path / "raw"),
                   "--retries", "1", "--timeout", "5"])
    assert code == 1
    assert not list((tmp_path / "raw").glob("*.part"))
