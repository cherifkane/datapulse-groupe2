#!/usr/bin/env python3
"""Génère dashboard/datapulse.json (Grafana) : les 8 indicateurs + la supervision.

    python dashboard/build_dashboard.py

Règles (décision D14) : AUCUN panneau ne dépend du sélecteur de temps de Grafana, car les window_end sont
en temps simulé (juillet 2025, décalés de 35 jours à chaque boucle). On lit les dernières lignes
de Cassandra, on trie et on limite avec des transformations. Rafraîchissement : 30 s.

Si le plugin Cassandra change son modèle de requête, ne modifier que `cql()` ci-dessous.
"""
import json
from pathlib import Path

DS = {"type": "hadesarchitect-cassandra-datasource", "uid": "${ds}"}
OUT = Path(__file__).with_name("datapulse.json")


def cql(ref: str, query: str) -> dict:
    """Une requête CQL brute du plugin hadesarchitect-cassandra-datasource (v3)."""
    return {"refId": ref, "datasource": DS, "queryType": "query", "rawQuery": True, "target": query}


def sort_limit(field: str, n: int, desc: bool = True) -> list:
    return [{"id": "sortBy", "options": {"sort": [{"field": field, "desc": desc}]}},
            {"id": "limit", "options": {"limitField": n}}]


def thresholds(steps):
    return {"mode": "absolute", "steps": [{"color": c, "value": v} for c, v in steps]}


def table(pid, title, desc, x, y, w, h, targets, transformations=(), overrides=()):
    return {"id": pid, "type": "table", "title": title, "description": desc, "datasource": DS,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": targets,
            "transformations": list(transformations),
            "fieldConfig": {"defaults": {"custom": {"align": "auto", "cellOptions": {"type": "auto"}}},
                            "overrides": list(overrides)},
            "options": {"showHeader": True, "cellHeight": "sm"}}


def color_cell(field, steps, unit=None, mode="color-text"):
    props = [{"id": "custom.cellOptions", "value": {"type": mode}},
             {"id": "thresholds", "value": thresholds(steps)}]
    if unit:
        props.append({"id": "unit", "value": unit})
    return {"matcher": {"id": "byName", "options": field}, "properties": props}


def text(pid, x, y, w, h, md):
    return {"id": pid, "type": "text", "title": "", "gridPos": {"x": x, "y": y, "w": w, "h": h},
            "options": {"mode": "markdown", "content": md}}


DEV = [("red", None), ("orange", -50), ("green", -20), ("orange", 20), ("red", 50)]
panels = [
    text(1, 0, 0, 24, 3,
         "**DataPulse – NYC Yellow Taxi.** Indicateurs temps réel : fenêtres en **temps simulé** "
         "(rejeu accéléré de juillet 2025) ; « 60 dernières minutes » = 60 minutes simulées. "
         "Données rafraîchies toutes les 30 s depuis Cassandra. Sources : NYC TLC Trip Records "
         "(conditions d'utilisation NYC.gov)."),

    table(2, "Indicateur 1 – Courses démarrées sur les 60 dernières minutes (temps simulé), top 15 zones",
          "Temps réel. Fenêtre glissante 60 min, pas de 5 min.", 0, 3, 12, 9,
          [cql("A", "SELECT zone_id, trips_60m, window_end, written_at FROM g2.demand_zone_current")],
          sort_limit("trips_60m", 15)),

    {"id": 3, "type": "barchart", "title": "Indicateur 2 – Courses par minute sur le réseau (fenêtre 5 min, temps simulé)",
     "description": "Temps réel. 60 dernières valeurs écrites ; l'axe X est l'heure simulée.", "datasource": DS,
     "gridPos": {"x": 12, "y": 3, "w": 12, "h": 9},
     "targets": [cql("A", "SELECT window_end, trips_per_min FROM g2.network_rate WHERE scope = 'nyc' LIMIT 60")],
     "transformations": [
         {"id": "convertFieldType", "options": {"conversions": [
             {"targetField": "window_end", "destinationType": "string", "dateFormat": "HH:mm"}]}},
         {"id": "sortBy", "options": {"sort": [{"field": "window_end"}]}}],
     "fieldConfig": {"defaults": {"unit": "short"}, "overrides": []},
     "options": {"xField": "window_end", "orientation": "vertical", "legend": {"showLegend": False},
                 "xTickLabelRotation": -45}},

    table(4, "Indicateur 3 – Durée moyenne des courses terminées sur 15 min, par zone de départ (minutes)",
          "Temps réel. Fenêtre 15 min, pas de 5 min.", 0, 12, 12, 9,
          [cql("A", "SELECT zone_id, avg_duration_min, trips_15m, window_end FROM g2.duration_zone_current")],
          sort_limit("avg_duration_min", 15),
          [color_cell("avg_duration_min", [("green", None), ("orange", 20), ("red", 35)], "m")]),

    table(5, "Indicateur 4 – Demande des 60 dernières minutes vs moyenne historique (même heure, même jour), plus fortes hausses",
          "Croisé flux + historique. Référence interpolée entre deux moyennes horaires (hypothèse d'uniformité "
          "dans l'heure). Écart en %.", 12, 12, 12, 9,
          [cql("A", "SELECT zone_id, trips_60m, hist_ref, deviation_pct FROM g2.demand_zone_current")],
          sort_limit("deviation_pct", 15),
          [color_cell("deviation_pct", DEV, "percent", "color-background")]),

    table(6, "Indicateur 5 – Durée moyenne en direct vs médiane historique (zones avec au moins 10 courses dans la fenêtre)",
          "Croisé flux + historique. Affiché à partir de 10 courses dans la fenêtre de 15 min.", 0, 21, 12, 9,
          [cql("A", "SELECT zone_id, avg_duration_min, hist_median_min, deviation_pct, trips_15m FROM g2.duration_zone_current")],
          [{"id": "filterByValue", "options": {"type": "include", "match": "all", "filters": [
              {"fieldName": "trips_15m", "config": {"id": "greaterOrEqual", "options": {"value": 10}}}]}},
           *sort_limit("deviation_pct", 15)],
          [color_cell("deviation_pct", DEV, "percent", "color-background")]),

    table(7, "Indicateur 6 – Profil de demande moyen par jour de semaine × heure (carte de chaleur, 1 = lundi)",
          "Batch (historique janvier–juin 2025). Moyenne de courses par heure pour l'ensemble du réseau.",
          12, 21, 12, 9,
          [cql("A", "SELECT dow, hour, avg_trips FROM g2.demand_heatmap")],
          [{"id": "groupingToMatrix", "options": {"columnField": "hour", "rowField": "dow", "valueField": "avg_trips"}}],
          [{"matcher": {"id": "byRegexp", "options": "^[0-9]+$"},
            "properties": [{"id": "custom.cellOptions", "value": {"type": "color-background", "mode": "gradient"}},
                           {"id": "thresholds", "value": thresholds([("green", None), ("yellow", 1500), ("orange", 3000), ("red", 4500)])},
                           {"id": "decimals", "value": 0}]}]),

    table(8, "Indicateur 7 – Top 10 des zones de départ par mois (batch)",
          "Batch. 10 zones par mois, du plus récent au plus ancien.", 0, 30, 12, 10,
          [cql("A", "SELECT month, rank, zone_name, trips FROM g2.top_zones_month")],
          [{"id": "sortBy", "options": {"sort": [{"field": "month", "desc": True}, {"field": "rank"}]}}]),

    table(9, "Indicateur 8 – Vitesse moyenne (mph) par heure, zones clés (batch)",
          "Batch. Vitesse pondérée = distance / durée. Zones : 132 JFK, 138 LaGuardia, 161 Midtown Center, "
          "236 Upper East Side N., 237 Upper East Side S., 79 East Village. Plus la vitesse est basse, plus la zone est congestionnée.",
          12, 30, 12, 10,
          [cql("A", "SELECT zone_id, hour, avg_speed_mph FROM g2.speed_zone_hour WHERE zone_id IN (132, 138, 161, 236, 237, 79)")],
          [{"id": "groupingToMatrix", "options": {"columnField": "hour", "rowField": "zone_id", "valueField": "avg_speed_mph"}}],
          [{"matcher": {"id": "byRegexp", "options": "^[0-9]+$"},
            "properties": [{"id": "custom.cellOptions", "value": {"type": "color-background", "mode": "gradient"}},
                           {"id": "thresholds", "value": thresholds([("red", None), ("orange", 8), ("green", 14)])},
                           {"id": "decimals", "value": 1}]}]),

    table(10, "Supervision – fraîcheur des jobs (horloge réelle)",
          "written_at est l'heure RÉELLE d'écriture ; le capteur Airflow alerte au-delà de 5 minutes.",
          0, 40, 24, 5,
          [cql("A", "SELECT job_name, written_at, rows_written FROM g2.pipeline_heartbeat")]),
]

for p in panels:
    if "targets" in p:
        p["transformations"] = [{"id": "merge", "options": {}}] + p.get("transformations", [])

dashboard = {
    "uid": "datapulse-t1", "title": "DataPulse – NYC Yellow Taxi (T1)", "tags": ["datapulse", "t1"],
    "schemaVersion": 39, "version": 1, "editable": False, "timezone": "utc",
    "refresh": "30s", "time": {"from": "now-1h", "to": "now"},
    "timepicker": {"hidden": True, "refresh_intervals": ["10s", "30s", "1m"]},
    "templating": {"list": [{"name": "ds", "label": "Source", "type": "datasource",
                             "query": "hadesarchitect-cassandra-datasource"}]}, "annotations": {"list": []}, "panels": panels,
}

if __name__ == "__main__":
    OUT.write_text(json.dumps(dashboard, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"{OUT} écrit : {len(panels)} panneaux, rafraîchissement {dashboard['refresh']}")
