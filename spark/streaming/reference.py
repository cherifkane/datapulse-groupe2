"""
reference.py - Tables de référence historiques (g2_gold.ref_*) jointes au flux.

Jointure flux-statique : les références sont de petites tables (265 zones x 168 créneaux
horaires) calculées en batch par Mouslimatou. Elles sont relues depuis Iceberg au plus
toutes les REF_RELOAD_SECONDS (1 h par défaut) : une table recalculée chaque nuit par le DAG
est donc prise en compte sans redémarrer le streaming. (Un DataFrame statique lu une fois
au démarrage resterait figé sur l'ancien instantané Iceberg.)

Tant qu'une table n'existe pas (ou est vide), on joint une référence vide : les indicateurs
1, 2 et 3 sont publiés normalement, les écarts (4 et 5) restent NULL. Le job ne tombe pas.
"""
from __future__ import annotations

import logging
import time
from typing import Callable, Optional

from pyspark.sql import DataFrame, SparkSession

import contract as C
from stream_common import empty_reference

LOG = logging.getLogger("streaming.reference")
RETRY_WHEN_MISSING_S = 60      # table absente : on réessaie vite, la livraison est attendue


class ReferenceCache:
    def __init__(self, ttl_seconds: float = C.REF_RELOAD_SECONDS,
                 load_demande: Optional[Callable[[SparkSession], DataFrame]] = None,
                 load_duree: Optional[Callable[[SparkSession], DataFrame]] = None,
                 clock: Callable[[], float] = time.monotonic):
        self.ttl = ttl_seconds
        self._load = {"demande": load_demande or (lambda s: s.table(C.T_REF_DEMANDE)),
                      "duree": load_duree or (lambda s: s.table(C.T_REF_DUREE))}
        self.clock = clock
        self._df: dict[str, DataFrame] = {}
        self._loaded_at: dict[str, float] = {}
        self._missing: dict[str, bool] = {}

    def _get(self, spark: SparkSession, kind: str) -> DataFrame:
        age = self.clock() - self._loaded_at.get(kind, float("-inf"))
        limit = RETRY_WHEN_MISSING_S if self._missing.get(kind, True) else self.ttl
        if kind not in self._df or age >= limit:
            try:
                df = self._load[kind](spark).cache()
                n = df.count()                       # matérialise le cache
                if n == 0:
                    raise ValueError("table de référence vide")
                old = self._df.get(kind)
                self._df[kind], self._missing[kind] = df, False
                if old is not None:
                    old.unpersist()
                LOG.info("référence %s (re)chargée : %d lignes", kind, n)
            except Exception as exc:                 # table absente, vide ou illisible
                if kind not in self._df or self._missing.get(kind, True):
                    self._df[kind] = empty_reference(spark, kind)
                    self._missing[kind] = True
                    LOG.warning("référence %s indisponible (%s) : écarts NULL jusqu'à sa livraison",
                                kind, str(exc).splitlines()[0][:120])
                else:
                    LOG.warning("rechargement de la référence %s impossible, ancienne version conservée", kind)
            self._loaded_at[kind] = self.clock()
        return self._df[kind]

    def demande(self, spark: SparkSession) -> DataFrame:
        return self._get(spark, "demande")

    def duree(self, spark: SparkSession) -> DataFrame:
        return self._get(spark, "duree")
