"""
stream_common.py - Logique de calcul du streaming, SANS entrées-sorties.

Tout ce qui est ici ne fait que transformer des DataFrames : on peut donc le tester
avec une session Spark locale et de petits jeux de données (tests/test_streaming_*.py),
sans Kafka, Iceberg ni Cassandra. Les écritures sont dans sinks.py.

Chaîne de traitement (voir aussi docs/rapport/ch07_streaming.md) :

    Kafka -> parse_events -> with_motif_rejet -> (valides) -> withWatermark
          -> dropDuplicates -> fenêtres (indicateurs 1, 2, 3)
          -> [foreachBatch] jointure avec les références -> indicateurs 4 et 5
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

import contract as C

# Schéma JSON des messages Kafka (contrat 3.3). event_time et ingest_ts arrivent en
# texte ISO 8601 et sont convertis ensuite : un format inattendu donne NULL (et un rejet)
# au lieu de faire échouer toute la lecture.
EVENT_SCHEMA = T.StructType([
    T.StructField("trip_id", T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("event_time", T.StringType()),
    T.StructField("pu_location_id", T.IntegerType()),
    T.StructField("do_location_id", T.IntegerType()),
    T.StructField("duration_s", T.DoubleType()),
    T.StructField("distance_mi", T.DoubleType()),
    T.StructField("total_amount", T.DoubleType()),
    T.StructField("ingest_ts", T.StringType()),
    T.StructField("replay_loop", T.IntegerType()),
])

EVENT_COLUMNS = ["trip_id", "event_type", "event_time", "pu_location_id", "do_location_id",
                 "duration_s", "distance_mi", "total_amount", "ingest_ts", "replay_loop"]

# Colonnes de la table de sortie g2_gold.indicateurs_temps_reel
INDICATOR_COLUMNS = ["indicateur", "zone_id", "debut_fenetre", "fin_fenetre", "valeur",
                     "valeur_reference", "ecart_pct", "nb_courses", "ingest_ts_max"]


# --------------------------------------------------------------------------- #
# 1. Lecture et nettoyage
# --------------------------------------------------------------------------- #
def parse_events(raw: DataFrame) -> DataFrame:
    """Message brut (colonne ``value``, texte ou binaire) -> colonnes typées.

    On garde le texte d'origine dans ``valeur`` (utile pour la quarantaine) ainsi que
    ``partition`` / ``offset`` quand la source les fournit (Kafka).
    """
    parsed = F.from_json(F.col("value").cast("string"), EVENT_SCHEMA)
    extra = [c for c in ("partition", "offset") if c in raw.columns]
    df = raw.select(F.col("value").cast("string").alias("valeur"), parsed.alias("e"), *extra)
    return (df.select("valeur", *extra, "e.*")
              # try_cast : un horodatage illisible donne NULL (-> quarantaine) au lieu de faire
              # échouer le job (Spark 4 est en mode ANSI par défaut, Spark 3.5 non : même résultat).
              .withColumn("event_time", F.expr("try_cast(event_time AS timestamp)"))
              .withColumn("ingest_ts", F.expr("try_cast(ingest_ts AS timestamp)")))


def _zone_invalide(c: Column) -> Column:
    return c.isNull() | (c < C.ZONE_MIN) | (c > C.ZONE_MAX)


def with_motif_rejet(df: DataFrame) -> DataFrame:
    """Ajoute ``motif_rejet`` : NULL si l'événement est valide, sinon la PREMIÈRE règle violée.

    Les règles sont volontairement les mêmes que celles du silver batch (voir contract.py).
    """
    c = F.col
    is_depose = c("event_type") == "depose"
    motif = (
        F.when(c("trip_id").isNull() | c("event_type").isNull() | c("event_time").isNull(),
               "json_invalide_ou_champ_manquant")
        .when(~c("event_type").isin("prise_en_charge", "depose"), "type_evenement_inconnu")
        .when(_zone_invalide(c("pu_location_id")), "zone_depart_invalide")
        .when(is_depose & _zone_invalide(c("do_location_id")), "zone_arrivee_invalide")
        .when(is_depose & (c("duration_s").isNull() | (c("duration_s") < C.MIN_DURATION_S)
                           | (c("duration_s") > C.MAX_DURATION_S)), "duree_aberrante")
        .when(is_depose & c("distance_mi").isNotNull()
              & ((c("distance_mi") < 0) | (c("distance_mi") > C.MAX_DISTANCE_MI)), "distance_aberrante")
        .when(is_depose & c("total_amount").isNotNull() & (c("total_amount") < 0), "montant_negatif")
    )
    return df.withColumn("motif_rejet", motif)


def valid_events(df_parsed: DataFrame) -> DataFrame:
    """Événements valides, uniquement les colonnes du contrat."""
    return with_motif_rejet(df_parsed).filter(F.col("motif_rejet").isNull()).select(*EVENT_COLUMNS)


def watermarked_unique(events: DataFrame, watermark: str = C.WATERMARK) -> DataFrame:
    """Watermark sur le temps de l'événement + dédoublonnage.

    Le producteur est « au moins une fois » : après un redémarrage il peut rejouer quelques
    secondes d'événements. Sans dédoublonnage ils seraient comptés deux fois. event_time fait
    partie de la clé pour que l'état de dédoublonnage soit purgé avec la watermark.
    """
    return (events.withWatermark("event_time", watermark)
                  .dropDuplicates(["trip_id", "event_type", "event_time"]))


# --------------------------------------------------------------------------- #
# 2. Indicateurs fenêtrés (flux) : 1, 2 et 3
# --------------------------------------------------------------------------- #
def ind1_pickups_per_zone(ev: DataFrame, window: str = C.IND1_WINDOW, slide: str = C.IND1_SLIDE) -> DataFrame:
    """Indicateur 1 : courses démarrées sur 60 min simulées par zone de départ.

    Le pas de glissement (5 min par défaut) fixe la taille de l'état : un pas de 1 min
    multiplierait par 5 le nombre de fenêtres ouvertes par zone (60 au lieu de 12).
    """
    return (ev.filter(F.col("event_type") == "prise_en_charge")
              .groupBy(F.window("event_time", window, slide).alias("w"), F.col("pu_location_id").alias("zone_id"))
              .agg(F.count(F.lit(1)).alias("nb_courses"), F.max("ingest_ts").alias("ingest_ts_max"))
              .select("zone_id", F.col("w.start").alias("debut_fenetre"), F.col("w.end").alias("fin_fenetre"),
                      "nb_courses", "ingest_ts_max"))


def ind2_network_per_minute(ev: DataFrame, window: str = C.IND2_WINDOW, slide: str = C.IND2_SLIDE) -> DataFrame:
    """Indicateur 2 : courses par minute sur tout le réseau (fenêtre 5 min, pas 1 min)."""
    return (ev.filter(F.col("event_type") == "prise_en_charge")
              .groupBy(F.window("event_time", window, slide).alias("w"))
              .agg(F.count(F.lit(1)).alias("nb_courses"), F.max("ingest_ts").alias("ingest_ts_max"))
              .select(F.col("w.start").alias("debut_fenetre"), F.col("w.end").alias("fin_fenetre"),
                      "nb_courses", "ingest_ts_max")
              .withColumn("valeur", F.col("nb_courses") / F.lit(float(C.IND2_WINDOW_MINUTES))))


def ind3_duration_per_zone(ev: DataFrame, window: str = C.IND3_WINDOW, slide: str = C.IND3_SLIDE) -> DataFrame:
    """Indicateur 3 : durée moyenne (secondes) des courses terminées, par zone de départ, sur 15 min."""
    return (ev.filter(F.col("event_type") == "depose")
              .groupBy(F.window("event_time", window, slide).alias("w"), F.col("pu_location_id").alias("zone_id"))
              .agg(F.avg("duration_s").alias("duree_moyenne_s"), F.count(F.lit(1)).alias("nb_courses"),
                   F.max("ingest_ts").alias("ingest_ts_max"))
              .select("zone_id", F.col("w.start").alias("debut_fenetre"), F.col("w.end").alias("fin_fenetre"),
                      "duree_moyenne_s", "nb_courses", "ingest_ts_max"))


# --------------------------------------------------------------------------- #
# 3. Jointure flux-statique avec l'historique : indicateurs 4 et 5
# --------------------------------------------------------------------------- #
def ecart_pct(valeur: Column, reference: Column) -> Column:
    """Écart en % = (valeur - référence) / référence * 100. NULL si la référence est absente ou nulle."""
    return F.when(reference.isNotNull() & (reference > 0), (valeur - reference) / reference * 100.0)


def jour_iso(ts: Column) -> Column:
    """Jour de semaine ISO : 1 = lundi ... 7 = dimanche (dayofweek de Spark : 1 = dimanche)."""
    return ((F.dayofweek(ts) + 5) % 7) + 1


def add_demand_reference(windows: DataFrame, ref: DataFrame) -> DataFrame:
    """Ajoute ``valeur_reference`` et ``ecart_pct`` à l'indicateur 1 (colonne ``nb_courses``).

    La table de référence donne la moyenne de courses PAR HEURE CALENDAIRE (zone x jour x
    heure). Une fenêtre de 60 min glissante (ex. 13:35-14:35) chevauche deux heures
    calendaires ; la référence est donc la moyenne pondérée par le chevauchement :

        réf = moy(13 h) * 25/60 + moy(14 h) * 35/60

    Comparer à la seule « heure de la fin de fenêtre » biaiserait l'écart d'une dizaine de
    pourcents aux heures où la demande monte ou descend vite (matin, soir).
    """
    rc = C.REF_DEMANDE_COLS

    def _ref(k: str) -> DataFrame:      # une copie de la référence par heure calendaire jointe (k = 1 ou 2)
        return F.broadcast(ref.select(F.col(rc["zone"]).alias(f"rz{k}"), F.col(rc["jour"]).alias(f"rj{k}"),
                                      F.col(rc["heure"]).alias(f"rh{k}"), F.col(rc["moyenne"]).alias(f"rm{k}")))

    h1 = F.date_trunc("hour", F.col("debut_fenetre"))
    h2 = h1 + F.expr("INTERVAL 1 HOUR")
    dur = F.unix_timestamp("fin_fenetre") - F.unix_timestamp("debut_fenetre")
    w1 = F.least(F.lit(1.0), (F.unix_timestamp(h2) - F.unix_timestamp("debut_fenetre")) / dur)  # part dans l'heure 1
    df = windows.withColumn("_h1", h1).withColumn("_h2", h2).withColumn("_w1", w1)
    df = (df.join(_ref(1), (F.col("zone_id") == F.col("rz1")) & (jour_iso(F.col("_h1")) == F.col("rj1"))
                  & (F.hour(F.col("_h1")) == F.col("rh1")), "left")
            .join(_ref(2), (F.col("zone_id") == F.col("rz2")) & (jour_iso(F.col("_h2")) == F.col("rj2"))
                  & (F.hour(F.col("_h2")) == F.col("rh2")), "left"))
    ref_col = F.when(F.col("_w1") >= 1.0, F.col("rm1")).otherwise(
        F.col("rm1") * F.col("_w1") + F.col("rm2") * (1.0 - F.col("_w1")))
    return (df.withColumn("valeur_reference", ref_col)
              .withColumn("ecart_pct", ecart_pct(F.col("nb_courses").cast("double"), F.col("valeur_reference")))
              .drop("_h1", "_h2", "_w1", "rz1", "rj1", "rh1", "rm1", "rz2", "rj2", "rh2", "rm2"))


def add_duration_reference(windows: DataFrame, ref: DataFrame, min_courses: int = C.MIN_COURSES_IND5) -> DataFrame:
    """Indicateur 5 : durée moyenne en direct vs médiane historique de la zone.

    Affiché seulement à partir de ``min_courses`` courses dans la fenêtre (sinon trop bruité).
    NB : on compare une MOYENNE à une MÉDIANE (choix de la fiche de cadrage) ; la durée est
    asymétrique, donc l'écart est légèrement positif même quand tout est normal.
    """
    rc = C.REF_DUREE_COLS
    r = ref.select(F.col(rc["zone"]).alias("rz"), F.col(rc["mediane"]).alias("valeur_reference"))
    df = (windows.filter(F.col("nb_courses") >= min_courses)
                 .join(F.broadcast(r), F.col("zone_id") == F.col("rz"), "left").drop("rz"))
    return df.withColumn("ecart_pct", ecart_pct(F.col("duree_moyenne_s"), F.col("valeur_reference")))


# --------------------------------------------------------------------------- #
# 4. Mise en forme commune des lignes d'indicateurs
# --------------------------------------------------------------------------- #
def as_indicator_rows(df: DataFrame, code: str, valeur: str, *, zone: bool = True,
                      reference: bool = False) -> DataFrame:
    """Ramène n'importe quel indicateur au schéma de g2_gold.indicateurs_temps_reel."""
    return df.select(
        F.lit(code).alias("indicateur"),
        (F.col("zone_id").cast("int") if zone else F.lit(None).cast("int")).alias("zone_id"),
        "debut_fenetre", "fin_fenetre",
        F.col(valeur).cast("double").alias("valeur"),
        (F.col("valeur_reference").cast("double") if reference else F.lit(None).cast("double")).alias("valeur_reference"),
        (F.col("ecart_pct").cast("double") if reference else F.lit(None).cast("double")).alias("ecart_pct"),
        F.col("nb_courses").cast("long").alias("nb_courses"),
        "ingest_ts_max",
    )


def empty_reference(spark, kind: str) -> DataFrame:
    """Référence vide (tant que Mouslimatou n'a pas livré les tables) : les écarts restent NULL."""
    if kind == "demande":
        rc = C.REF_DEMANDE_COLS
        schema = T.StructType([T.StructField(rc["zone"], T.IntegerType()), T.StructField(rc["jour"], T.IntegerType()),
                               T.StructField(rc["heure"], T.IntegerType()), T.StructField(rc["moyenne"], T.DoubleType())])
    else:
        rc = C.REF_DUREE_COLS
        schema = T.StructType([T.StructField(rc["zone"], T.IntegerType()), T.StructField(rc["mediane"], T.DoubleType())])
    return spark.createDataFrame([], schema)
