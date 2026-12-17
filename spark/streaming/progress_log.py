"""
progress_log.py - Journalise la progression de chaque requête de streaming (une ligne JSON par micro-lot).

Sert aux mesures du rapport : débit traité, durée d'un lot, taille de l'état (numRowsTotal),
lignes écartées par la watermark (numRowsDroppedByWatermark), watermark courante.
    docker logs streaming | grep '\\[PROGRESS\\]'
"""
import json
import logging

from pyspark.sql.streaming import StreamingQueryListener

LOG = logging.getLogger("streaming.progress")


def summarize(progress: dict) -> dict:
    ops = progress.get("stateOperators") or []
    return {
        "query": progress.get("name"),
        "batch": progress.get("batchId"),
        "rows_in": progress.get("numInputRows"),
        "in_per_s": progress.get("inputRowsPerSecond"),
        "done_per_s": progress.get("processedRowsPerSecond"),
        "trigger_ms": (progress.get("durationMs") or {}).get("triggerExecution"),
        "state_rows": sum(o.get("numRowsTotal", 0) for o in ops),
        "state_bytes": sum(o.get("memoryUsedBytes", 0) for o in ops),
        "dropped_by_watermark": sum(o.get("numRowsDroppedByWatermark", 0) for o in ops),
        "watermark": (progress.get("eventTime") or {}).get("watermark"),
        "max_event_time": (progress.get("eventTime") or {}).get("max"),
    }


class ProgressLogger(StreamingQueryListener):
    def onQueryStarted(self, event):
        LOG.info("[PROGRESS] requête démarrée : %s", event.name)

    def onQueryProgress(self, event):
        if event.progress.numInputRows or event.progress.stateOperators:
            LOG.info("[PROGRESS] %s", json.dumps(summarize(json.loads(event.progress.json))))

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        LOG.warning("[PROGRESS] requête terminée : %s exception=%s", event.id, event.exception)
