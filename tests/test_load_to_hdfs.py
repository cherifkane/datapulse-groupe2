"""Tests de load_to_hdfs.py : moteur factice en mémoire + faux serveur WebHDFS (sans Docker)."""
import http.server
import json
import sys
import threading
import urllib.parse
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingestion"))
import load_to_hdfs as h  # noqa: E402


class FakeHdfs:
    """Mini système de fichiers en mémoire avec la même interface que les vrais moteurs."""

    def __init__(self):
        self.files: dict[str, bytes] = {}

    def mkdir(self, path): pass

    def put(self, local, dest): self.files[dest] = Path(local).read_bytes()

    def rm(self, path):
        for k in [k for k in self.files if k == path or k.startswith(path + "/")]:
            del self.files[k]

    def mv(self, src, dest):
        for k in [k for k in self.files if k.startswith(src + "/")]:
            self.files[dest + k[len(src):]] = self.files.pop(k)

    def ls(self, path):
        return {k.rsplit("/", 1)[1]: len(v) for k, v in self.files.items() if k.rsplit("/", 1)[0] == path}


@pytest.fixture()
def raw(tmp_path):
    d = tmp_path / "raw"
    d.mkdir()
    (d / "yellow_tripdata_2025-03.parquet").write_bytes(b"x" * 100)
    (d / "taxi_zone_lookup.csv").write_bytes(b"LocationID\n1\n")
    return d


def test_deux_executions_donnent_les_memes_fichiers(raw):
    fs = FakeHdfs()
    f = raw / "yellow_tripdata_2025-03.parquet"
    h.replace_partition(fs, "yellow_trips", "2025-03-01", [f])
    first = dict(fs.files)
    h.replace_partition(fs, "yellow_trips", "2025-03-01", [f])
    assert fs.files == first
    assert list(first) == ["/datalake/g2/bronze/yellow_trips/date=2025-03-01/yellow_tripdata_2025-03.parquet"]


def test_le_remplacement_supprime_les_fichiers_obsoletes(raw):
    fs = FakeHdfs()
    fs.files["/datalake/g2/bronze/yellow_trips/date=2025-03-01/ancien.parquet"] = b"vieux"
    h.replace_partition(fs, "yellow_trips", "2025-03-01", [raw / "yellow_tripdata_2025-03.parquet"])
    assert not any("ancien" in k for k in fs.files)
    assert not any("_tmp" in k for k in fs.files)


def test_taille_incorrecte_est_detectee_et_la_partition_reste_intacte(raw):
    class Tronque(FakeHdfs):
        def put(self, local, dest): self.files[dest] = b"x"  # fichier tronqué
    fs = Tronque()
    fs.files["/datalake/g2/bronze/yellow_trips/date=2025-03-01/bon.parquet"] = b"ok"
    with pytest.raises(RuntimeError):
        h.replace_partition(fs, "yellow_trips", "2025-03-01", [raw / "yellow_tripdata_2025-03.parquet"])
    assert "/datalake/g2/bronze/yellow_trips/date=2025-03-01/bon.parquet" in fs.files
    assert not any("_tmp" in k for k in fs.files)


def test_juillet_refuse(raw):
    assert h.main(["--raw", str(raw), "--months", "2025-07"]) == 1


def test_parse_ls():
    out = ("Found 2 items\n"
           "-rw-r--r--   1 root supergroup   59200000 2026-12-13 10:00 /a/yellow_tripdata_2025-01.parquet\n"
           "drwxr-xr-x   - root supergroup          0 2026-12-13 10:00 /a/sousdossier\n")
    assert h.parse_ls(out) == {"yellow_tripdata_2025-01.parquet": 59200000}


class FakeWebHdfs(http.server.BaseHTTPRequestHandler):
    store: dict[str, bytes] = {}

    def log_message(self, *a): pass

    def _parse(self):
        u = urllib.parse.urlparse(self.path)
        return urllib.parse.unquote(u.path).removeprefix("/webhdfs/v1"), {k: v[0] for k, v in urllib.parse.parse_qs(u.query).items()}

    def _send(self, code, body=b"", headers=None):
        self.send_response(code)
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _j(self, obj): self._send(200, json.dumps(obj).encode())

    def do_PUT(self):
        path, q = self._parse()
        op = q["op"]
        if op == "CREATE" and "datanode" not in q:
            self._send(307, headers={"Location": f"http://127.0.0.1:{self.server.server_port}{self.path}&datanode=1"})
        elif op == "CREATE":
            self.store[path] = self.rfile.read(int(self.headers["Content-Length"]))
            self._send(201)
        elif op == "MKDIRS":
            self._j({"boolean": True})
        elif op == "RENAME":
            dest = q["destination"]
            for k in [k for k in self.store if k.startswith(path + "/")]:
                self.store[dest + k[len(path):]] = self.store.pop(k)
            self._j({"boolean": True})

    def do_DELETE(self):
        path, _ = self._parse()
        for k in [k for k in self.store if k == path or k.startswith(path + "/")]:
            del self.store[k]
        self._j({"boolean": True})

    def do_GET(self):
        path, _ = self._parse()
        items = [{"pathSuffix": k.rsplit("/", 1)[1], "length": len(v), "type": "FILE"}
                 for k, v in self.store.items() if k.rsplit("/", 1)[0] == path]
        if not items:
            self._send(404, b"{}")
        else:
            self._j({"FileStatuses": {"FileStatus": items}})


def test_moteur_webhdfs_idempotent(raw):
    FakeWebHdfs.store = {}
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), FakeWebHdfs)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        be = h.WebHdfsBackend(f"http://127.0.0.1:{srv.server_port}")
        f = raw / "yellow_tripdata_2025-03.parquet"
        h.replace_partition(be, "yellow_trips", "2025-03-01", [f])
        first = dict(FakeWebHdfs.store)
        h.replace_partition(be, "yellow_trips", "2025-03-01", [f])
        assert FakeWebHdfs.store == first
        assert list(first) == ["/datalake/g2/bronze/yellow_trips/date=2025-03-01/yellow_tripdata_2025-03.parquet"]
    finally:
        srv.shutdown()
