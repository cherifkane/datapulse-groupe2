"""Console DataPulse : navigation entre les interfaces et opérations courantes en un clic.

Servie par Caddy sous /console/ (authentification de base : correcteur = lecture, admin = actions).
Caddy transmet l'utilisateur authentifié dans l'en-tête X-Console-User ; ce service n'est PAS publié sur
l'hôte, il n'est donc joignable que par Caddy. Aucune commande libre : chaque action est une liste d'arguments
prédéfinie (jamais de shell), les paramètres sont validés, les requêtes SQL/CQL libres sont en lecture seule.

Le conteneur pilote Docker par le socket (docker CLI) : c'est un accès très privilégié, d'où la liste blanche.
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import threading
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

from fastapi import APIRouter, FastAPI, Header, HTTPException
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel

PROJECT = os.getenv("COMPOSE_PROJECT_NAME", "datapulse")
REPO = os.getenv("REPO_DIR", "/repo")
SELF_SERVICE = "console"
ADMIN_USER = os.getenv("CONSOLE_ADMIN_USER", "admin")
API_URL = os.getenv("API_HEALTH_URL", "http://api:8000/health")
MEMORY_BUDGET_MIB = int(os.getenv("MEMORY_BUDGET_MIB", str(11 * 1024)))
STATIC = Path(__file__).with_name("static")
BEELINE = ["/opt/spark/bin/beeline", "-u", "jdbc:hive2://localhost:10000", "-n", "admin", "--silent=true"]
MONTHS = ["2025-01", "2025-02", "2025-03", "2025-04", "2025-05", "2025-06"]
DAGS = ("datapulse_daily", "supervision_streaming")

router = APIRouter(prefix="/console")
app = FastAPI(title="DataPulse Console", docs_url=None, redoc_url=None, openapi_url=None)


# ----------------------------------------------------------------------------- docker
def sh(argv: list[str], timeout: int = 30) -> tuple[int, str]:
    """Exécute une commande (sans shell) et renvoie (code, sortie)."""
    try:
        p = subprocess.run(argv, capture_output=True, text=True, timeout=timeout, cwd=REPO if os.path.isdir(REPO) else None)
        return p.returncode, (p.stdout or "") + (p.stderr or "")
    except subprocess.TimeoutExpired:
        return 124, f"délai dépassé ({timeout} s)"
    except FileNotFoundError as exc:
        return 127, f"commande introuvable : {exc}"


def containers() -> list[dict]:
    fmt = '{{.Names}}|{{.Label "com.docker.compose.service"}}|{{.State}}|{{.Status}}|{{.Image}}'
    code, out = sh(["docker", "ps", "-a", "--filter", f"label=com.docker.compose.project={PROJECT}", "--format", fmt])
    res = []
    for line in out.splitlines():
        parts = line.split("|")
        if len(parts) < 5:
            continue
        name, service, state, status, image = parts[:5]
        health = "healthy" if "(healthy)" in status else "unhealthy" if "(unhealthy)" in status else \
            "starting" if "health: starting" in status else ""
        res.append({"container": name, "service": service, "state": state, "status": status, "health": health,
                    "image": image, "oneshot": service.endswith("-init")})
    return sorted(res, key=lambda c: c["service"])


def container_of(service: str) -> str:
    for c in containers():
        if c["service"] == service:
            return c["container"]
    raise HTTPException(404, f"service inconnu ou absent : {service}")


def parse_mib(txt: str) -> float:
    m = re.match(r"\s*([\d.]+)\s*([KMG]i?B|B)", txt)
    if not m:
        return 0.0
    v, u = float(m.group(1)), m.group(2).upper()
    return {"B": v / 1048576, "KB": v / 1024, "KIB": v / 1024, "MB": v, "MIB": v, "GB": v * 1024, "GIB": v * 1024}.get(u, 0.0)


def stats() -> dict:
    code, out = sh(["docker", "stats", "--no-stream", "--format", "{{.Name}}|{{.MemUsage}}|{{.MemPerc}}|{{.CPUPerc}}"], 60)
    by_container = {c["container"]: c["service"] for c in containers()}
    rows = []
    for line in out.splitlines():
        p = line.split("|")
        if len(p) < 4 or p[0] not in by_container:
            continue
        used = p[1].split("/")[0]
        rows.append({"service": by_container[p[0]], "mem_mib": round(parse_mib(used), 1),
                     "limit": p[1].split("/")[-1].strip(), "mem_pct": p[2].strip(), "cpu": p[3].strip()})
    rows.sort(key=lambda r: -r["mem_mib"])
    total = round(sum(r["mem_mib"] for r in rows), 1)
    return {"rows": rows, "total_mib": total, "budget_mib": MEMORY_BUDGET_MIB, "ok": total <= MEMORY_BUDGET_MIB,
            "taken_at": time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime())}


def health_api() -> dict:
    try:
        with urllib.request.urlopen(API_URL, timeout=4) as r:
            return json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        try:
            return json.loads(e.read().decode())
        except Exception:  # noqa: BLE001
            return {"api": "erreur", "cassandra": "down", "streaming": "inconnu"}
    except Exception:  # noqa: BLE001
        return {"api": "injoignable", "cassandra": "?", "streaming": "inconnu"}


def producer_rate() -> str:
    try:
        c = container_of("producer")
    except HTTPException:
        return ""
    _, out = sh(["docker", "logs", "--tail", "60", c], 15)
    lines = [l for l in out.splitlines() if "[RATE]" in l]
    return lines[-1][-220:] if lines else ""


# ----------------------------------------------------------------------------- validation
READ_ONLY_SQL = re.compile(r"^\s*(select|show|describe|desc|explain|with)\b", re.I)
FORBIDDEN_SQL = re.compile(r"\b(insert|update|delete|drop|alter|create|call|merge|truncate|grant|revoke|set|use|add|refresh|msck|optimize)\b", re.I)
READ_ONLY_CQL = re.compile(r"^\s*(select|describe|desc)\b", re.I)
FORBIDDEN_CQL = re.compile(r"\b(insert|update|delete|drop|alter|create|truncate|grant|revoke|batch|copy|source|capture|login)\b", re.I)


def check_query(q: str, allow: re.Pattern, forbid: re.Pattern, what: str) -> str:
    q = (q or "").strip().rstrip(";").strip()
    if not q or len(q) > 2000:
        raise HTTPException(400, f"requête {what} vide ou trop longue")
    if ";" in q:
        raise HTTPException(400, "une seule instruction à la fois")
    if not allow.match(q) or forbid.search(q):
        raise HTTPException(400, f"seules les requêtes {what} en lecture seule sont autorisées")
    return q


# ----------------------------------------------------------------------------- jobs
JOBS: dict[str, dict] = {}
JOBS_LOCK = threading.Lock()
NOISE = ("Failed to create directory", "No such file or directory", "Beeline version", "Closing: 0", "Connecting to", "Connected to:",
         "Driver: Hive JDBC", "Transaction isolation", "Loaded API auth backend")


def start_job(action: str, argv: list[str], timeout: int = 180, env: dict | None = None, title: str = "") -> dict:
    with JOBS_LOCK:
        for j in JOBS.values():
            if j["action"] == action and j["status"] == "running":
                raise HTTPException(409, f"« {title or action} » est déjà en cours")
        jid = uuid.uuid4().hex[:10]
        job = {"id": jid, "action": action, "title": title or action, "status": "running", "returncode": None,
               "lines": [f"$ {' '.join(argv)[:300]}"], "started": time.time(), "ended": None}
        JOBS[jid] = job
        for old in sorted(JOBS.values(), key=lambda j: j["started"])[:-40]:
            JOBS.pop(old["id"], None)

    def run():
        penv = dict(os.environ, **(env or {}))
        try:
            p = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1,
                                 cwd=REPO if os.path.isdir(REPO) else None, env=penv)
            killer = threading.Timer(timeout, p.kill)
            killer.start()
            for line in p.stdout:                                # type: ignore[union-attr]
                line = line.rstrip("\n")
                if not any(n in line for n in NOISE):
                    job["lines"].append(line)
            p.wait()
            killer.cancel()
            job["returncode"] = p.returncode
            if p.returncode in (-9, 137):
                job["lines"].append(f"(interrompu : délai de {timeout} s dépassé)")
        except Exception as exc:  # noqa: BLE001
            job["lines"].append(f"ERREUR : {exc}")
            job["returncode"] = 1
        job["ended"] = time.time()
        job["status"] = "done" if job["returncode"] == 0 else "failed"

    threading.Thread(target=run, daemon=True).start()
    return {"job_id": jid}


# ----------------------------------------------------------------------------- droits
def require_admin(user: str | None) -> None:
    if user != ADMIN_USER:
        raise HTTPException(403, "lecture seule : connectez-vous avec le compte admin pour lancer des actions")


class Params(BaseModel):
    month: str | None = None
    force: bool = False
    service: str | None = None
    query: str | None = None
    quick: bool = False
    lines: int = 200


# ----------------------------------------------------------------------------- lecture
@router.get("/")
def index():
    return FileResponse(STATIC / "index.html", headers={"Cache-Control": "no-store"})


@router.get("/api/me")
def me(x_console_user: str | None = Header(default=None)):
    return {"user": x_console_user or "?", "admin": x_console_user == ADMIN_USER}


@router.get("/api/overview")
def overview():
    cs = containers()
    running = [c for c in cs if c["state"] == "running" and not c["oneshot"]]
    permanent = [c for c in cs if not c["oneshot"]]
    bad = [c["service"] for c in cs if (c["oneshot"] and c["state"] == "exited" and "Exited (0)" not in c["status"])
           or (not c["oneshot"] and (c["state"] != "running" or c["health"] in ("unhealthy",)))]
    return {"services": cs, "running": len(running), "permanent": len(permanent), "problems": bad,
            "api": health_api(), "producer": producer_rate()}


@router.get("/api/stats")
def get_stats():
    return stats()


@router.get("/api/logs/{service}")
def logs(service: str, lines: int = 200):
    name = container_of(service)
    _, out = sh(["docker", "logs", "--tail", str(max(10, min(lines, 1000))), "--timestamps", name], 20)
    return {"service": service, "text": out}


@router.get("/api/jobs/{job_id}")
def job_status(job_id: str, since: int = 0):
    j = JOBS.get(job_id)
    if not j:
        raise HTTPException(404, "tâche inconnue")
    return {"id": j["id"], "title": j["title"], "status": j["status"], "returncode": j["returncode"],
            "lines": j["lines"][since:], "next": len(j["lines"]),
            "elapsed": round((j["ended"] or time.time()) - j["started"], 1)}


# ----------------------------------------------------------------------------- actions (admin)
@router.post("/api/actions/{name}")
def action(name: str, p: Params, x_console_user: str | None = Header(default=None)):
    require_admin(x_console_user)

    if name == "restart":
        if not p.service or p.service == SELF_SERVICE:
            raise HTTPException(400, "service invalide")
        c = container_of(p.service)
        return start_job(f"restart:{p.service}", ["docker", "restart", c], 120, title=f"Redémarrer {p.service}")

    if name == "start":
        if not p.service or p.service == SELF_SERVICE:
            raise HTTPException(400, "service invalide")
        return start_job(f"start:{p.service}", ["docker", "start", container_of(p.service)], 120, title=f"Démarrer {p.service}")

    if name == "stop":
        if not p.service or p.service in (SELF_SERVICE, "caddy"):
            raise HTTPException(400, "service invalide (la console et caddy ne peuvent pas être arrêtés d'ici)")
        return start_job(f"stop:{p.service}", ["docker", "stop", container_of(p.service)], 120, title=f"Arrêter {p.service}")

    if name == "verify":
        argv = ["bash", f"{REPO}/verify.sh"] + (["--quick"] if p.quick else [])
        return start_job("verify", argv, 200, env={"TERM": "dumb"}, title="Vérification de la plateforme (verify.sh)")

    if name == "init_tables":
        return start_job("init_tables", ["docker", "exec", container_of("spark-thrift"), *BEELINE, "-f", "/sql/10_streaming_tables.sql"],
                         120, title="Créer les tables Iceberg du streaming")

    if name == "trigger_month":
        if p.month not in MONTHS:
            raise HTTPException(400, f"mois invalide (attendu : {', '.join(MONTHS)})")
        conf = json.dumps({"month": p.month, "force": bool(p.force)})
        return start_job("trigger_month", ["docker", "exec", container_of("airflow-scheduler"), "airflow", "dags", "trigger",
                                           "datapulse_daily", "--conf", conf], 60, title=f"Lancer datapulse_daily pour {p.month}")

    if name == "unpause_dags":
        sched = container_of("airflow-scheduler")
        script = " && ".join(f"docker exec {sched} airflow dags unpause {d}" for d in DAGS)
        return start_job("unpause_dags", ["bash", "-c", script], 90, title="Activer les DAGs Airflow")

    if name == "airflow_runs":
        sched = container_of("airflow-scheduler")
        script = " ; ".join(f"echo '== {d}' ; docker exec {sched} airflow dags list-runs -d {d} -o plain | head -8" for d in DAGS)
        return start_job("airflow_runs", ["bash", "-c", script], 90, title="Derniers runs Airflow")

    if name == "sql":
        q = check_query(p.query or "", READ_ONLY_SQL, FORBIDDEN_SQL, "SQL")
        return start_job("sql", ["docker", "exec", container_of("spark-thrift"), *BEELINE, "--outputformat=table", "-e", q],
                         120, title="Requête SQL (Spark Thrift)")

    if name == "cql":
        q = check_query(p.query or "", READ_ONLY_CQL, FORBIDDEN_CQL, "CQL")
        return start_job("cql", ["docker", "exec", container_of("cassandra"), "cqlsh", "-e", q], 60, title="Requête CQL (Cassandra)")

    raise HTTPException(404, f"action inconnue : {name}")


app.include_router(router)


@app.get("/")
def root():
    return JSONResponse({"console": "/console/"})

