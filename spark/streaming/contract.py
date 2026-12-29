"""
contract.py - Tous les noms et seuils partagés avec les autres membres, au même endroit.

Si Mouhamad (Cassandra) ou Mouslimatou (tables de référence, règles du silver) changent
un nom ou un seuil, on ne modifie QUE ce fichier (ou la variable d'environnement
correspondante). Chaque entrée dit avec qui elle doit rester alignée.
"""
import os


def _env(name, default, cast=str):
    raw = os.environ.get(name)
    return cast(raw) if raw not in (None, "") else default


# --- Catalogue Iceberg ---------------------------------------------------------
# Nom du catalogue Spark dans lequel vivent bronze / silver / gold (infra/spark-defaults.conf,
# propriété spark.sql.catalog.<nom>). Valeur alignée sur l'infra de Mouhamad (« lake »).
CATALOG = _env("ICEBERG_CATALOG", "lake")   # défini par infra/spark (spark.sql.catalog.lake)


def table(zone: str, name: str) -> str:
    return f"{CATALOG}.{_env('ICEBERG_NAMESPACE_PREFIX', 'g2_')}{zone}.{name}"


T_BRONZE_EVENTS = table("bronze", "trip_events_raw")             # écrite par Gorgui (contrat 3.2)
T_SILVER_EVENTS = table("silver", "trip_events")                  # écrite par Gorgui
T_SILVER_QUARANTINE = table("silver", "trip_events_quarantine")   # ajout de Gorgui (rejets du flux)
T_GOLD_INDICATEURS = table("gold", "indicateurs_temps_reel")      # écrite par Gorgui

# --- Tables de référence (Mouslimatou, livrées à J5) ------------------------------
T_REF_DEMANDE = table("gold", "ref_historique_demande")
T_REF_DUREE = table("gold", "ref_duree_mediane_zone")

# Colonnes attendues dans les tables de référence : À CONFIRMER avec Mouslimatou.
REF_DEMANDE_COLS = {
    "zone": "zone_id",
    "jour": "jour_semaine",     # 1 = lundi ... 7 = dimanche (norme ISO)  <- à confirmer
    "heure": "heure",           # 0..23
    "moyenne": "moyenne_courses",  # moyenne de courses PAR HEURE CALENDAIRE, zéros inclus
}
REF_DUREE_COLS = {
    "zone": "zone_id",
    "mediane": "duree_mediane_s",  # secondes
}

# --- Cassandra (Mouhamad, contrat 3.4) ---------------------------------------------
CASSANDRA_KEYSPACE = _env("CASSANDRA_KEYSPACE", "g2")
# Schéma v1.1 (serving/cassandra/schema.cql) : valeurs COURANTES, une ligne par zone (upsert).
CASSANDRA_TABLE_DEMANDE = _env("CASSANDRA_TABLE_DEMANDE", "demand_zone_current")      # indicateurs 1 + 4
CASSANDRA_TABLE_DUREE = _env("CASSANDRA_TABLE_DUREE", "duration_zone_current")        # indicateurs 3 + 5
CASSANDRA_TABLE_RESEAU = _env("CASSANDRA_TABLE_RESEAU", "network_rate")               # indicateur 2 (série)
CASSANDRA_TABLE_HEARTBEAT = _env("CASSANDRA_TABLE_HEARTBEAT", "pipeline_heartbeat")   # supervision (D9)
HEARTBEAT_JOB = "streaming_indicators"
NETWORK_SCOPE = "nyc"

# --- Indicateurs : codes stockés dans la colonne ``indicateur`` ---------------------
IND_1 = "1"   # courses démarrées sur 60 min simulées, par zone de départ
IND_2 = "2"   # courses par minute sur tout le réseau (fenêtre 5 min, pas 1 min)
IND_3 = "3"   # durée moyenne des courses terminées, par zone de départ, sur 15 min
IND_4 = "4"   # indicateur 1 comparé à la moyenne historique (écart en %)
IND_5 = "5"   # indicateur 3 comparé à la médiane historique (écart en %)

# --- Fenêtres ---------------------------------------------------------------------
WATERMARK = _env("WATERMARK", "10 minutes")
IND1_WINDOW, IND1_SLIDE = "60 minutes", _env("IND1_SLIDE", "5 minutes")
IND2_WINDOW, IND2_SLIDE = "5 minutes", "1 minute"
IND3_WINDOW, IND3_SLIDE = "15 minutes", _env("IND3_SLIDE", "5 minutes")
IND2_WINDOW_MINUTES = 5
MIN_COURSES_IND5 = _env("MIN_COURSES_IND5", 10, int)   # affichage de l'indicateur 5 (fiche de cadrage)

# --- Règles de nettoyage du flux ----------------------------------------------------
# À ALIGNER avec les règles du silver batch de Mouslimatou : si le batch écarte les
# durées < 60 s, le flux doit faire pareil, sinon l'indicateur 5 compare des choses
# différentes (moyenne en direct vs médiane historique).
ZONE_MIN, ZONE_MAX = 1, 263                # 264 = Unknown, 265 = N/A dans la table des zones TLC
MIN_DURATION_S = _env("MIN_DURATION_S", 60, int)
MAX_DURATION_S = _env("MAX_DURATION_S", 6 * 3600, int)
MAX_DISTANCE_MI = _env("MAX_DISTANCE_MI", 100.0, float)

# --- Exécution ---------------------------------------------------------------------
KAFKA_BOOTSTRAP = _env("KAFKA_BOOTSTRAP", _env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))   # KAFKA_BOOTSTRAP = nom du .env commun
KAFKA_TOPIC = _env("KAFKA_TOPIC", _env("KAFKA_TOPIC_PREFIX", "g2.") + "events")
CHECKPOINT_BASE = _env("STREAMING_CHECKPOINT_DIR", _env("CHECKPOINT_DIR", "hdfs://namenode:8020/datalake/g2/_checkpoints") + "/streaming")
TRIGGER_SECONDS = _env("TRIGGER_SECONDS", 30, int)             # indicateurs -> Cassandra (<= 60 s)
STORAGE_TRIGGER_SECONDS = _env("STORAGE_TRIGGER_SECONDS", 120, int)  # bronze / silver (moins de petits fichiers)
MAX_OFFSETS_PER_TRIGGER = _env("MAX_OFFSETS_PER_TRIGGER", 30000, int)
STARTING_OFFSETS = _env("STARTING_OFFSETS", "earliest")
SHUFFLE_PARTITIONS = _env("SHUFFLE_PARTITIONS", 2, int)        # défaut Spark = 200 : inutile ici, et figé par le checkpoint
REF_RELOAD_SECONDS = _env("REF_RELOAD_SECONDS", 3600, int)     # rechargement des tables de référence
CASSANDRA_ENABLED = _env("CASSANDRA_ENABLED", "1") in ("1", "true", "True")
CASSANDRA_HOST = _env("CASSANDRA_HOST", "cassandra")
