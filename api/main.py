"""API REST DataPulse (bonus +2) : 3 indicateurs servis depuis Cassandra + route /health.

    uvicorn main:app --host 0.0.0.0 --port 8000

GET /health                          état de l'API et de Cassandra (200 ou 503), fraîcheur du streaming
GET /indicators/demand-zones         indicateurs 1 et 4 : courses sur 60 min (temps simulé) et écart à l'historique
GET /indicators/network-rate         indicateur 2 : courses par minute sur le réseau (série récente)
GET /indicators/top-zones            indicateur 7 : top 10 des zones de départ d'un mois (?month=2025-03)

Les horodatages window_end sont en TEMPS SIMULÉ (rejeu de juillet 2025) ; written_at est l'heure réelle.
"""
from __future__ import annotations

import os
import threading
from datetime import datetime, timezone

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse

HOST = os.getenv("CASSANDRA_HOST", "cassandra")
PORT = int(os.getenv("CASSANDRA_PORT", "9042"))
KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "datapulse")
STREAM_JOB = "streaming_indicators"
MAX_AGE_S = int(os.getenv("HEALTH_MAX_AGE_S", "300"))

app = FastAPI(title="DataPulse API", version="1.0", root_path=os.getenv("API_ROOT_PATH", ""),
              description="Indicateurs NYC Yellow Taxi (T1) servis depuis Cassandra.")

_lock = threading.Lock()
_state: dict = {"cluster": None, "session": None}


def get_session():
    """Session Cassandra paresseuse, partagée ; une panne n'empêche pas l'API de démarrer."""
    with _lock:
        if _state["session"] is None:
            from cassandra.cluster import Cluster  # noqa: PLC0415
            _state["cluster"] = Cluster([HOST], port=PORT, connect_timeout=5)
            _state["session"] = _state["cluster"].connect(KEYSPACE)
        return _state["session"]


def _iso(ts: datetime | None) -> str | None:
    return None if ts is None else ts.replace(tzinfo=timezone.utc).isoformat()


def _rows(cql: str, params=()):
    try:
        return list(get_session().execute(cql, params))
    except Exception as exc:  # noqa: BLE001 : toute panne Cassandra devient un 503 lisible
        with _lock:                                # forcer une reconnexion au prochain appel
            _state["session"] = None
        raise HTTPException(status_code=503, detail=f"Cassandra indisponible : {type(exc).__name__}") from exc


@app.get("/health")
def health():
    body = {"api": "ok", "cassandra": "down", "streaming_age_s": None, "streaming": "inconnu"}
    try:
        rows = list(get_session().execute(
            "SELECT written_at FROM pipeline_heartbeat WHERE job_name = %s", (STREAM_JOB,)))
        body["cassandra"] = "ok"
        if rows and rows[0].written_at is not None:
            age = (datetime.now(timezone.utc) - rows[0].written_at.replace(tzinfo=timezone.utc)).total_seconds()
            body["streaming_age_s"] = round(age)
            body["streaming"] = "ok" if age <= MAX_AGE_S else "périmé"
        else:
            body["streaming"] = "aucune écriture"
    except Exception:  # noqa: BLE001
        with _lock:
            _state["session"] = None
        return JSONResponse(body, status_code=503)
    return body


@app.get("/indicators/demand-zones")
def demand_zones(limit: int = Query(10, ge=1, le=300)):
    rows = _rows("SELECT zone_id, window_end, trips_60m, hist_ref, deviation_pct, written_at "
                 "FROM demand_zone_current")
    rows.sort(key=lambda r: (r.trips_60m or 0), reverse=True)
    return [{"zone_id": r.zone_id, "window_end_simulated": _iso(r.window_end), "trips_60m": r.trips_60m,
             "hist_ref": r.hist_ref, "deviation_pct": r.deviation_pct, "written_at": _iso(r.written_at)}
            for r in rows[:limit]]


@app.get("/indicators/network-rate")
def network_rate(limit: int = Query(30, ge=1, le=500)):
    rows = _rows("SELECT window_end, trips_per_min, written_at FROM network_rate "
                 "WHERE scope = %s LIMIT %s", ("nyc", limit))
    return [{"window_end_simulated": _iso(r.window_end), "trips_per_min": r.trips_per_min,
             "written_at": _iso(r.written_at)} for r in rows]


@app.get("/indicators/top-zones")
def top_zones(month: str = Query("2025-06", pattern=r"^\d{4}-\d{2}$")):
    rows = _rows("SELECT rank, zone_id, zone_name, trips FROM top_zones_month WHERE month = %s", (month,))
    if not rows:
        raise HTTPException(status_code=404, detail=f"aucun top zones pour {month} (mois chargés : 2025-01 à 2025-06)")
    return [{"rank": r.rank, "zone_id": r.zone_id, "zone": r.zone_name, "trips": r.trips} for r in rows]
