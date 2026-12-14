#!/usr/bin/env python3
"""
producer.py - Producteur Kafka du projet DataPulse (Groupe 2, T1 Mobilité urbaine).

Rejoue un mois de courses Yellow Taxi (juillet 2025) sous forme de deux événements
par course, dans le topic Kafka ``trips`` :

* ``prise_en_charge`` : émis à l'heure de prise en charge (zone de départ) ;
* ``depose``          : émis à l'heure de dépose (zones, durée, distance, montant).

Contrat d'événement (plan S2/S3, section 3.3) :
    trip_id, event_type, event_time (ISO 8601, heure locale de New York, temps SIMULÉ),
    pu_location_id, [do_location_id, duration_s, distance_mi, total_amount (depose)],
    ingest_ts (ISO 8601 UTC, temps RÉEL d'émission), replay_loop.
Clé du message = pu_location_id (texte) : les deux événements d'une course tombent
dans la même partition et restent ordonnés.

Principes de conception
-----------------------
* Les événements sont triés par (event_time, type, course) une seule fois, avec numpy
  (7 millions d'événements tiennent dans quelques centaines de Mo ; on ne construit
  le JSON qu'au moment de l'envoi).
* Cadencement sur une horloge MONOTONE : l'événement i est dû à
  ``t_depart_boucle + (event_time[i] - event_time[0]) / REPLAY_SPEED`` ; on ne
  « dort » jamais un temps fixe par message, donc aucune dérive.
* Boucle continue : à la fin du mois on reprend au début en ajoutant 35 jours
  (5 semaines) aux horodatages -> temps croissant et même jour de semaine.
  Le trou de temps simulé entre deux boucles n'est PAS attendu en temps réel.
* Reprise : la position (boucle, index) est sauvegardée dans un fichier d'état ;
  après un redémarrage du conteneur le rejeu repart là où il s'était arrêté, ce qui
  évite de faire revenir le temps simulé en arrière (les événements seraient alors
  tous « en retard » pour la watermark de Spark). Livraison au moins une fois : les
  quelques événements rejoués sont dédoublonnés côté Spark.
* Fiabilité : acks=all, producteur idempotent, reprises avec attente croissante
  (librdkafka), reconnexion automatique, arrêt propre avec vidage (flush).

Usage
-----
    python producer.py                      # rejeu permanent (service Docker)
    python producer.py --analyze            # choisir REPLAY_SPEED (heures creuses)
    python producer.py --dry-run --max-events 10   # affiche des événements, sans Kafka
Toute la configuration passe par des variables d'environnement (voir ``Config``).
"""
from __future__ import annotations

import argparse
import json
import logging
import math
import os
import signal
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Callable, Optional

import numpy as np

LOG = logging.getLogger("producer")
_EPOCH = datetime(1970, 1, 1)

PRISE_EN_CHARGE = "prise_en_charge"
DEPOSE = "depose"
_TYPE_NAMES = (PRISE_EN_CHARGE, DEPOSE)  # index 0 / 1 dans le planning trié


# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #
def _env(name: str, default, cast=str):
    raw = os.environ.get(name)
    return cast(raw) if raw not in (None, "") else default


@dataclass
class Config:
    bootstrap_servers: str = "kafka:9092"
    topic: str = "trips"
    expected_partitions: int = 3
    replay_file: str = "/data/replay/yellow_tripdata_2025-07.parquet"
    state_file: str = "/data/replay/producer_state.json"
    replay_speed: float = 20.0          # facteur d'accélération (D5)
    loop_shift_days: int = 35           # 5 semaines : garde le jour de semaine
    log_interval_s: float = 10.0        # débit journalisé toutes les 10 s
    linger_ms: int = 50                 # regroupement des envois (débit)
    message_timeout_ms: int = 0         # 0 = infini (on ne perd rien si Kafka tombe)
    max_burst: int = 5000               # événements max émis par tour de boucle
    max_catchup_s: float = 30.0         # au-delà, on ré-ancre l'horloge (pas de rafale)
    min_rate: float = 12.0              # seuil retenu (D11 : 10 ev/s de l'énoncé + 20 % de marge)
    reset_state: bool = False

    @classmethod
    def from_env(cls) -> "Config":
        return cls(
            bootstrap_servers=_env("KAFKA_BOOTSTRAP", _env("KAFKA_BOOTSTRAP_SERVERS", cls.bootstrap_servers)),
            topic=_env("KAFKA_TOPIC", cls.topic),
            expected_partitions=_env("KAFKA_EXPECTED_PARTITIONS", cls.expected_partitions, int),
            replay_file=_env("REPLAY_FILE", cls.replay_file),
            state_file=_env("PRODUCER_STATE_FILE", cls.state_file),
            replay_speed=_env("REPLAY_SPEED", cls.replay_speed, float),
            loop_shift_days=_env("LOOP_SHIFT_DAYS", cls.loop_shift_days, int),
            log_interval_s=_env("LOG_INTERVAL_S", cls.log_interval_s, float),
            linger_ms=_env("KAFKA_LINGER_MS", cls.linger_ms, int),
            message_timeout_ms=_env("KAFKA_MESSAGE_TIMEOUT_MS", cls.message_timeout_ms, int),
            max_burst=_env("MAX_BURST", cls.max_burst, int),
            max_catchup_s=_env("MAX_CATCHUP_S", cls.max_catchup_s, float),
            min_rate=_env("MIN_RATE", cls.min_rate, float),
            reset_state=_env("RESET_STATE", "0") in ("1", "true", "True"),
        )


# --------------------------------------------------------------------------- #
# Chargement des courses et construction du planning (fonctions pures)
# --------------------------------------------------------------------------- #
@dataclass
class Trips:
    """Courses retenues, en tableaux numpy (temps = secondes depuis 1970, heure locale NYC)."""
    file_tag: str
    row: np.ndarray        # numéro de ligne d'origine dans le fichier Parquet
    pu_ts: np.ndarray
    do_ts: np.ndarray
    pu: np.ndarray         # zone de départ
    do: np.ndarray         # zone d'arrivée
    dist: np.ndarray       # miles (NaN si absent)
    amt: np.ndarray        # dollars (NaN si absent)
    month_start_s: int
    stats: dict = field(default_factory=dict)

    @property
    def n(self) -> int:
        return int(self.pu_ts.shape[0])


@dataclass
class Schedule:
    """Événements triés : temps, type (0 prise en charge / 1 dépose), index de course."""
    time: np.ndarray
    type: np.ndarray
    trip: np.ndarray

    @property
    def n(self) -> int:
        return int(self.time.shape[0])


_PARQUET_COLUMNS = {
    "pickup": "tpep_pickup_datetime",
    "dropoff": "tpep_dropoff_datetime",
    "pu": "PULocationID",
    "do": "DOLocationID",
    "dist": "trip_distance",
    "amt": "total_amount",
}


def _ts_seconds(col):
    """Colonne Arrow timestamp -> (int64 secondes, masque de validité)."""
    import pyarrow as pa
    import pyarrow.compute as pc

    arr = pc.cast(col.combine_chunks(), pa.timestamp("s"), safe=False)
    valid = ~np.asarray(pc.is_null(arr).to_numpy(zero_copy_only=False))
    secs = pc.fill_null(arr, pa.scalar(0, pa.timestamp("s"))).to_numpy(zero_copy_only=False)
    return secs.astype("datetime64[s]").astype(np.int64), valid


def _int_col(col):
    import pyarrow as pa
    import pyarrow.compute as pc

    arr = col.combine_chunks()
    valid = ~np.asarray(pc.is_null(arr).to_numpy(zero_copy_only=False))
    vals = pc.fill_null(pc.cast(arr, pa.int64(), safe=False), 0).to_numpy(zero_copy_only=False)
    return vals.astype(np.int64), valid


def _float_col(col):
    import pyarrow as pa
    import pyarrow.compute as pc

    arr = pc.cast(col.combine_chunks(), pa.float64(), safe=False)
    return pc.fill_null(arr, float("nan")).to_numpy(zero_copy_only=False).astype(np.float64)


def release_memory() -> None:
    """Rend au système la mémoire temporaire du chargement (Arrow + malloc).
    Fait passer le producteur d'un pic ~800 Mo à ~400 Mo en régime établi (mesuré)."""
    try:
        import ctypes
        import pyarrow as pa

        pa.default_memory_pool().release_unused()
        ctypes.CDLL("libc.so.6").malloc_trim(0)
    except Exception:       # pas Linux/glibc : sans importance
        pass


def load_trips(path: str, loop_shift_days: int = 35) -> Trips:
    """Lit le Parquet du mois rejoué et ne garde que les courses rejouables.

    On écarte uniquement ce qui casserait le rejeu (horodatage ou zone manquants,
    dépose avant la prise en charge, prise en charge hors du mois dominant, dépose
    après la fin du mois). Les valeurs « bizarres » mais rejouables
    (durée de 10 h, distance de 0, zone 264...) restent volontairement dans le flux :
    c'est le job Spark qui les nettoie (zone silver).
    """
    import pyarrow.parquet as pq

    names = {n.lower(): n for n in pq.read_schema(path).names}
    cols = {}
    for key, wanted in _PARQUET_COLUMNS.items():
        if wanted.lower() not in names:
            raise KeyError(f"colonne {wanted!r} absente de {path} (colonnes : {sorted(names.values())})")
        cols[key] = names[wanted.lower()]
    tbl = pq.read_table(path, columns=list(cols.values()))
    n_total = tbl.num_rows

    pu_ts, ok_pu = _ts_seconds(tbl[cols["pickup"]])
    do_ts, ok_do = _ts_seconds(tbl[cols["dropoff"]])
    pu, ok_pul = _int_col(tbl[cols["pu"]])
    do, ok_dol = _int_col(tbl[cols["do"]])
    dist = _float_col(tbl[cols["dist"]])
    amt = _float_col(tbl[cols["amt"]])

    ok = ok_pu & ok_do & ok_pul & ok_dol
    if not ok.any():
        raise ValueError(f"aucune course exploitable dans {path}")
    # mois dominant des prises en charge (le fichier contient quelques dates parasites)
    months = pu_ts[ok].astype("datetime64[s]").astype("datetime64[M]")
    uniq, counts = np.unique(months, return_counts=True)
    month_start_s = int(uniq[counts.argmax()].astype("datetime64[s]").astype(np.int64))
    month_end_s = int((uniq[counts.argmax()] + np.timedelta64(1, "M")).astype("datetime64[s]").astype(np.int64))
    if month_end_s - month_start_s > loop_shift_days * 86400:
        raise ValueError("le décalage de boucle est plus court que le mois rejoué : le temps ne resterait pas croissant")

    # On ne garde que les courses ENTIÈREMENT dans le mois : sinon la fin de chaque boucle
    # serait une longue traîne de déposes isolées (débit proche de 0 pendant des dizaines
    # de minutes réelles) et le seuil de 10 événements/s ne serait pas tenu en continu.
    in_month = (pu_ts >= month_start_s) & (do_ts < month_end_s)
    positive = do_ts > pu_ts
    keep = ok & in_month & positive

    stats = {
        "lignes_fichier": int(n_total),
        "ecartees_valeur_manquante": int((~ok).sum()),
        "ecartees_hors_du_mois": int((ok & ~in_month).sum()),
        "ecartees_depose_avant_prise_en_charge": int((ok & in_month & ~positive).sum()),
        "courses_rejouees": int(keep.sum()),
        "mois_rejoue": str(uniq[counts.argmax()]),
    }
    tag = os.path.splitext(os.path.basename(path))[0]
    del tbl
    trips = Trips(
        file_tag=tag,
        row=np.nonzero(keep)[0].astype(np.int64),
        pu_ts=pu_ts[keep], do_ts=do_ts[keep], pu=pu[keep], do=do[keep],
        dist=dist[keep], amt=amt[keep], month_start_s=month_start_s, stats=stats,
    )
    release_memory()
    return trips


def build_schedule(tr: Trips) -> Schedule:
    """Deux événements par course, triés par (heure, type, course).

    À heure égale la prise en charge passe avant la dépose ; le tri est stable et
    déterministe, donc deux rejeux donnent exactement la même suite.
    """
    n = tr.n
    t = np.concatenate([tr.pu_ts, tr.do_ts])
    typ = np.concatenate([np.zeros(n, np.int8), np.ones(n, np.int8)])
    idx = np.concatenate([np.arange(n, dtype=np.int32)] * 2)
    order = np.lexsort((idx, typ, t))      # clé principale = dernière : t
    sched = Schedule(time=t[order], type=typ[order], trip=idx[order])
    del t, typ, idx, order
    release_memory()
    return sched


def iso_local(seconds: int) -> str:
    """Secondes (heure locale NYC) -> '2025-07-01T00:05:12' (sans fuseau, volontairement)."""
    return (_EPOCH + timedelta(seconds=int(seconds))).isoformat()


def _clean_num(x: float, ndigits: int = 2):
    return None if (x is None or math.isnan(x)) else round(float(x), ndigits)


def build_event(tr: Trips, sch: Schedule, i: int, loop: int, shift_s: int, ingest_iso: str) -> dict:
    """Construit le dictionnaire de l'événement n°i du planning pour la boucle ``loop``."""
    k = int(sch.trip[i])
    is_dropoff = int(sch.type[i]) == 1
    ev = {
        "trip_id": f"{tr.file_tag}-{int(tr.row[k])}-{loop}",
        "event_type": DEPOSE if is_dropoff else PRISE_EN_CHARGE,
        "event_time": iso_local(int(sch.time[i]) + loop * shift_s),
        "pu_location_id": int(tr.pu[k]),
    }
    if is_dropoff:
        ev["do_location_id"] = int(tr.do[k])
        ev["duration_s"] = int(tr.do_ts[k] - tr.pu_ts[k])
        ev["distance_mi"] = _clean_num(tr.dist[k])
        ev["total_amount"] = _clean_num(tr.amt[k])
    ev["ingest_ts"] = ingest_iso
    ev["replay_loop"] = loop
    return ev


def encode_event(ev: dict) -> tuple[bytes, bytes]:
    """(clé, valeur) du message Kafka. Clé = zone de départ en texte."""
    return str(ev["pu_location_id"]).encode(), json.dumps(ev, separators=(",", ":")).encode()


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


# --------------------------------------------------------------------------- #
# Aide au choix de REPLAY_SPEED (heures creuses)
# --------------------------------------------------------------------------- #
def analyze_rates(sched_time: np.ndarray, speeds, window_real_s: int = 600, step_real_s: int = 60) -> list[dict]:
    """Débit réel (événements/s d'horloge murale) en fenêtres glissantes de 10 minutes
    réelles, pour chaque facteur d'accélération candidat. Le minimum est ce qui doit
    rester >= 10 événements/s pour que le seuil de l'énoncé soit tenu « en continu ».
    """
    rel = (sched_time - sched_time[0]).astype(np.int64)
    horizon = int(rel[-1])
    out = []
    for sp in speeds:
        width, step = int(window_real_s * sp), max(1, int(step_real_s * sp))
        if horizon <= width:
            continue
        starts = np.arange(0, horizon - width, step, dtype=np.int64)
        counts = np.searchsorted(rel, starts + width, "left") - np.searchsorted(rel, starts, "left")
        rates = counts / float(window_real_s)
        out.append({"speed": float(sp), "min": float(rates.min()), "p5": float(np.percentile(rates, 5)),
                    "median": float(np.median(rates)), "mean": float(rates.mean()),
                    "max": float(rates.max())})
    return out


def recommend_speed(rows: list[dict], min_rate: float, margin: float = 1.0) -> Optional[float]:
    """Plus petit facteur dont le débit minimal (10 min glissantes) dépasse min_rate * marge (marge 1.0 : la marge de 20 % est déjà dans MIN_RATE=12)."""
    for r in rows:
        if r["min"] >= min_rate * margin:
            return r["speed"]
    return None


def run_analyze(cfg: Config) -> int:
    tr = load_trips(cfg.replay_file, cfg.loop_shift_days)
    sch = build_schedule(tr)
    print(f"Fichier : {cfg.replay_file}")
    print(f"Courses rejouées : {tr.n:,} -> {sch.n:,} événements ({json.dumps(tr.stats, ensure_ascii=False)})")
    span_s = int(sch.time[-1] - sch.time[0])
    print(f"Durée simulée : {span_s / 86400:.1f} jours ; débit moyen à vitesse réelle : {sch.n / span_s:.2f} ev/s")
    rows = analyze_rates(sch.time, speeds=range(5, 201))
    print("\nDébit réel (ev/s) en fenêtres glissantes de 10 min d'horloge murale")
    print(f"{'vitesse':>8} {'min':>8} {'p5':>8} {'médiane':>8} {'moyenne':>8} {'max':>8}")
    for r in rows:
        if r["speed"] in (10, 15, 20, 25, 30, 40, 50, 75, 100) or r["speed"] == recommend_speed(rows, cfg.min_rate):
            print(f"{r['speed']:>8.0f} {r['min']:>8.1f} {r['p5']:>8.1f} {r['median']:>8.1f} {r['mean']:>8.1f} {r['max']:>8.1f}")
    rec = recommend_speed(rows, cfg.min_rate)
    if rec is None:
        print(f"\nAucun facteur <= 200 ne garantit {cfg.min_rate} ev/s en continu.")
        return 1
    row = next(r for r in rows if r["speed"] == rec)
    print(f"\nRecommandation : REPLAY_SPEED={rec:.0f} (minimum {row['min']:.1f} ev/s, "
          f"moyenne {row['mean']:.1f} ev/s, pic {row['max']:.1f} ev/s, seuil {cfg.min_rate} ev/s, marge de 20 % déjà incluse)")
    return 0


# --------------------------------------------------------------------------- #
# Fichier d'état (reprise après redémarrage)
# --------------------------------------------------------------------------- #
def load_state(path: str, file_tag: str, n_events: int) -> tuple[int, int]:
    try:
        with open(path, encoding="utf-8") as f:
            st = json.load(f)
        if st.get("file") == file_tag and 0 <= int(st["position"]) < n_events and int(st["loop"]) >= 0:
            return int(st["loop"]), int(st["position"])
        LOG.warning("fichier d'état ignoré (autre fichier source ou position invalide) : %s", st)
    except FileNotFoundError:
        pass
    except Exception as exc:  # état corrompu : on repart de zéro plutôt que de planter
        LOG.warning("fichier d'état illisible (%s), départ à zéro", exc)
    return 0, 0


def save_state(path: str, file_tag: str, loop: int, position: int, speed: float) -> None:
    tmp = f"{path}.tmp"
    try:
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"file": file_tag, "loop": loop, "position": position, "speed": speed,
                       "saved_at": utc_now_iso()}, f)
        os.replace(tmp, path)       # écriture atomique
    except OSError as exc:
        LOG.warning("sauvegarde de l'état impossible : %s", exc)


# --------------------------------------------------------------------------- #
# Producteur
# --------------------------------------------------------------------------- #
class ReplayProducer:
    """Boucle de rejeu cadencée. ``producer`` suit l'interface de confluent_kafka.Producer
    (produce / poll / flush) : on peut donc l'injecter dans les tests."""

    def __init__(self, cfg: Config, tr: Trips, sch: Schedule, producer,
                 clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], None] = time.sleep):
        self.cfg, self.tr, self.sch, self.producer = cfg, tr, sch, producer
        self.clock, self.sleep = clock, sleep
        self.shift_s = cfg.loop_shift_days * 86400
        self.rel = (sch.time - sch.time[0]).astype(np.float64)
        self.stop = False
        self.fatal = False
        self.sent = 0
        self.delivered = 0
        self.failed = 0
        self.per_partition: dict[int, int] = {}
        self.loop = 0
        self.pos = 0
        self._last_fail_log = 0.0

    # -- callbacks Kafka ----------------------------------------------------
    def on_delivery(self, err, msg) -> None:
        if err is not None:
            self.failed += 1
            if self.clock() - self._last_fail_log > 5:
                LOG.warning("échec de livraison : %s", err)
                self._last_fail_log = self.clock()
        else:
            self.delivered += 1
            p = msg.partition()
            self.per_partition[p] = self.per_partition.get(p, 0) + 1

    def on_error(self, err) -> None:
        """Erreurs globales de librdkafka. Les pannes de broker sont transitoires
        (reconnexion automatique) ; seule une erreur fatale arrête le service."""
        if hasattr(err, "fatal") and err.fatal():
            LOG.error("erreur Kafka FATALE : %s -> arrêt (le conteneur redémarrera)", err)
            self.fatal = True
        else:
            LOG.warning("erreur Kafka (transitoire) : %s", err)

    # -- envoi ---------------------------------------------------------------
    def _send(self, i: int, loop: int) -> None:
        ev = build_event(self.tr, self.sch, i, loop, self.shift_s, utc_now_iso())
        key, value = encode_event(ev)
        while not self.stop:
            try:
                self.producer.produce(self.cfg.topic, key=key, value=value, on_delivery=self.on_delivery)
                self.sent += 1
                return
            except BufferError:             # file d'attente locale pleine : on laisse Kafka respirer
                self.producer.poll(0.5)

    # -- boucle principale -----------------------------------------------------
    def run(self, start_loop: int = 0, start_pos: int = 0, max_events: Optional[int] = None) -> int:
        cfg, n = self.cfg, self.sch.n
        speed = cfg.replay_speed
        self.loop, self.pos = start_loop, start_pos
        loop_start = self.clock() - self.rel[self.pos] / speed   # reprise : l'événement courant est dû maintenant
        t_log = self.clock()
        last_sent = last_deliv = 0
        emitted = 0
        LOG.info("rejeu démarré : boucle=%d position=%d/%d vitesse=x%.1f", self.loop, self.pos, n, speed)

        while not self.stop and not self.fatal:
            now = self.clock()
            burst = 0
            while self.pos < n and burst < cfg.max_burst and not self.stop:
                due = loop_start + self.rel[self.pos] / speed
                if due > now:
                    break
                lateness = now - due
                if lateness > cfg.max_catchup_s:        # panne/arrêt prolongé : pas de rafale
                    loop_start += lateness
                    LOG.warning("retard de %.0f s rattrapé en ré-ancrant l'horloge (pas de rafale)", lateness)
                    break
                self._send(self.pos, self.loop)
                self.pos += 1
                burst += 1
                emitted += 1
                if max_events is not None and emitted >= max_events:
                    self.stop = True
            self.producer.poll(0)

            if self.pos >= n and not self.stop:         # fin du mois : on reboucle, +35 jours
                loop_start += self.rel[-1] / speed + 1.0 / speed
                self.loop += 1
                self.pos = 0
                LOG.info("fin de boucle -> boucle %d (horodatages décalés de %d jours)",
                         self.loop, cfg.loop_shift_days * self.loop)

            now = self.clock()
            if now - t_log >= cfg.log_interval_s:
                dt = now - t_log
                parts = ",".join(f"p{p}={c}" for p, c in sorted(self.per_partition.items()))
                LOG.info("[RATE] rate_10s=%.1f ev/s sent_rate=%.1f ev/s sent=%d delivered=%d failed=%d "
                         "sim_time=%s loop=%d pos=%d/%d parts=%s",
                         (self.delivered - last_deliv) / dt, (self.sent - last_sent) / dt,
                         self.sent, self.delivered, self.failed,
                         iso_local(int(self.sch.time[min(self.pos, n - 1)]) + self.loop * self.shift_s),
                         self.loop, self.pos, n, parts or "-")
                save_state(cfg.state_file, self.tr.file_tag, self.loop, self.pos, speed)
                t_log, last_sent, last_deliv = now, self.sent, self.delivered

            if not self.stop and self.pos < n:
                wait = loop_start + self.rel[self.pos] / speed - self.clock()
                if wait > 0:
                    self.sleep(min(wait, 0.05))

        remaining = self.producer.flush(30)             # arrêt propre : vide les envois en attente
        if remaining:
            LOG.warning("%d messages non livrés au moment de l'arrêt", remaining)
        self.producer.poll(0)
        save_state(cfg.state_file, self.tr.file_tag, self.loop, self.pos, speed)
        LOG.info("arrêt : sent=%d delivered=%d failed=%d", self.sent, self.delivered, self.failed)
        return 2 if self.fatal else 0


# --------------------------------------------------------------------------- #
# Connexion à Kafka
# --------------------------------------------------------------------------- #
def make_kafka_producer(cfg: Config, on_error: Callable):
    from confluent_kafka import Producer

    return Producer({
        "bootstrap.servers": cfg.bootstrap_servers,
        "client.id": "datapulse-producer",
        # fiabilité : aucun doublon ni réordonnancement dû aux reprises
        "acks": "all",
        "enable.idempotence": True,
        "max.in.flight.requests.per.connection": 5,
        "message.timeout.ms": cfg.message_timeout_ms,
        # débit : on regroupe les messages avant l'envoi
        "linger.ms": cfg.linger_ms,
        "compression.type": "lz4",
        # reprises avec attente croissante + reconnexion automatique
        "retry.backoff.ms": 200,
        "retry.backoff.max.ms": 10000,
        "reconnect.backoff.ms": 500,
        "reconnect.backoff.max.ms": 10000,
        "socket.keepalive.enable": True,
        "error_cb": on_error,
    })


def wait_for_topic(producer, cfg: Config, should_stop: Callable[[], bool]) -> bool:
    """Attend que le broker réponde et que le topic existe (attente croissante, plafonnée à 30 s)."""
    delay = 1.0
    while not should_stop():
        try:
            md = producer.list_topics(cfg.topic, timeout=10)
            t = md.topics.get(cfg.topic)
            if t is not None and t.error is None and len(t.partitions) > 0:
                if len(t.partitions) != cfg.expected_partitions:
                    LOG.warning("le topic %s a %d partitions (attendu : %d)",
                                cfg.topic, len(t.partitions), cfg.expected_partitions)
                LOG.info("topic %s prêt (%d partitions)", cfg.topic, len(t.partitions))
                return True
            LOG.warning("topic %s absent ou en erreur (%s), nouvel essai dans %.0f s", cfg.topic,
                        None if t is None else t.error, delay)
        except Exception as exc:
            LOG.warning("broker injoignable (%s), nouvel essai dans %.0f s", exc, delay)
        time.sleep(delay)
        delay = min(delay * 2, 30.0)
    return False


class _DryRunProducer:
    """Faux producteur : affiche les messages au lieu de les envoyer (démonstration, tests)."""

    def __init__(self, show: bool = True):
        self.show = show
        self.messages: list[tuple[bytes, bytes]] = []

    def produce(self, topic, key=None, value=None, on_delivery=None):
        self.messages.append((key, value))
        if self.show:
            print(f"[{topic}] key={key.decode()} {value.decode()}")

    def poll(self, timeout=0):
        return 0

    def flush(self, timeout=None):
        return 0


# --------------------------------------------------------------------------- #
# Point d'entrée
# --------------------------------------------------------------------------- #
def main(argv: Optional[list[str]] = None) -> int:
    ap = argparse.ArgumentParser(description="Producteur Kafka DataPulse (rejeu Yellow Taxi)")
    ap.add_argument("--analyze", action="store_true", help="calcule le débit par vitesse et recommande REPLAY_SPEED")
    ap.add_argument("--dry-run", action="store_true", help="n'envoie rien : affiche les événements")
    ap.add_argument("--max-events", type=int, default=None, help="s'arrête après N événements")
    ap.add_argument("--speed", type=float, default=None, help="remplace REPLAY_SPEED")
    ap.add_argument("--fresh", action="store_true", help="ignore le fichier d'état (repart à la boucle 0)")
    args = ap.parse_args(argv)

    logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    cfg = Config.from_env()
    if args.speed:
        cfg.replay_speed = args.speed
    if args.analyze:
        return run_analyze(cfg)

    LOG.info("chargement de %s ...", cfg.replay_file)
    t0 = time.monotonic()
    tr = load_trips(cfg.replay_file, cfg.loop_shift_days)
    sch = build_schedule(tr)
    LOG.info("%d courses -> %d événements en %.1f s ; %s", tr.n, sch.n, time.monotonic() - t0,
             json.dumps(tr.stats, ensure_ascii=False))

    if args.dry_run:
        rp = ReplayProducer(cfg, tr, sch, _DryRunProducer())
        rp.cfg.state_file = os.devnull
        rp.cfg.replay_speed = max(cfg.replay_speed, 1e9)   # pas d'attente : on veut juste voir les messages
        return rp.run(max_events=args.max_events or 10)

    rp_holder: dict = {}
    producer = make_kafka_producer(cfg, lambda err: rp_holder["rp"].on_error(err))
    rp = ReplayProducer(cfg, tr, sch, producer)
    rp_holder["rp"] = rp

    def _stop(signum, _frame):
        LOG.info("signal %s reçu : arrêt propre", signum)
        rp.stop = True

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    if not wait_for_topic(producer, cfg, lambda: rp.stop):
        return 0
    loop, pos = (0, 0) if (args.fresh or cfg.reset_state) else load_state(cfg.state_file, tr.file_tag, sch.n)
    if (loop, pos) != (0, 0):
        LOG.info("reprise depuis le fichier d'état : boucle=%d position=%d", loop, pos)
    return rp.run(start_loop=loop, start_pos=pos, max_events=args.max_events)


if __name__ == "__main__":
    sys.exit(main())
