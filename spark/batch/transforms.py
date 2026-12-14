"""Transformations pures bronze -> silver -> gold (aucune E/S, donc testables).

Les jobs (bronze_load.py, bronze_to_silver.py, silver_to_gold.py) ne font que
lire, appeler ces fonctions, puis écrire. Tout le « métier » est ici.

Conventions (contrat d'équipe) :
  * heure locale de New York partout, jamais de conversion (session en UTC) ;
  * jour de la semaine ISO : 1 = lundi ... 7 = dimanche (PAS dayofweek() de
    Spark, où 1 = dimanche) ; le streaming de Gorgui doit utiliser iso_dow().
"""
from dataclasses import dataclass
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

# --------------------------------------------------------------------------
# 1. Schéma canonique des courses Yellow Taxi (noms en minuscules)
# --------------------------------------------------------------------------
TRIP_COLUMNS = [
    ("vendorid", "int"),
    ("tpep_pickup_datetime", "timestamp"),
    ("tpep_dropoff_datetime", "timestamp"),
    ("passenger_count", "int"),
    ("trip_distance", "double"),
    ("ratecodeid", "int"),
    ("store_and_fwd_flag", "string"),
    ("pulocationid", "int"),
    ("dolocationid", "int"),
    ("payment_type", "int"),
    ("fare_amount", "double"),
    ("extra", "double"),
    ("mta_tax", "double"),
    ("tip_amount", "double"),
    ("tolls_amount", "double"),
    ("improvement_surcharge", "double"),
    ("total_amount", "double"),
    ("congestion_surcharge", "double"),
    ("airport_fee", "double"),
    ("cbd_congestion_fee", "double"),  # nouvelle colonne TLC depuis janvier 2025
]

_SPARK_TYPES = {
    "int": T.IntegerType(), "double": T.DoubleType(),
    "string": T.StringType(), "timestamp": T.TimestampType(),
}


def bronze_trip_schema() -> T.StructType:
    """Schéma de bronze.yellow_trips_raw (colonnes canoniques + traçabilité)."""
    fields = [T.StructField(n, _SPARK_TYPES[t], True) for n, t in TRIP_COLUMNS]
    fields += [
        T.StructField("_source_file", T.StringType(), True),
        T.StructField("_ingest_date", T.DateType(), True),
    ]
    return T.StructType(fields)


def normalize_trip_columns(df: DataFrame) -> DataFrame:
    """Unifie un fichier mensuel TLC sur le schéma canonique.

    Les mois diffèrent par la casse (Airport_fee / airport_fee), par le type
    (passenger_count entier ou décimal) et par les colonnes présentes. On ne
    modifie pas les valeurs : on aligne seulement noms et types. NaN -> NULL
    (sinon CAST(NaN AS INT) donnerait silencieusement 0).
    """
    low = df.toDF(*[c.lower() for c in df.columns])
    cols = []
    for name, dtype in TRIP_COLUMNS:
        if name not in low.columns:
            cols.append(F.lit(None).cast(dtype).alias(name))
        elif dtype in ("int", "double"):
            c = F.col(name).cast("double")
            c = F.when(F.isnan(c), F.lit(None)).otherwise(c)
            cols.append(c.cast(dtype).alias(name))
        else:
            cols.append(F.col(name).cast(dtype).alias(name))
    return low.select(*cols)


def normalize_zone_columns(df: DataFrame) -> DataFrame:
    """taxi_zone_lookup.csv : LocationID,Borough,Zone,service_zone."""
    low = df.toDF(*[c.lower() for c in df.columns])
    return low.select(
        F.col("locationid").cast("int").alias("location_id"),
        F.col("borough").cast("string").alias("borough"),
        F.col("zone").cast("string").alias("zone"),
        F.col("service_zone").cast("string").alias("service_zone"),
    )


# --------------------------------------------------------------------------
# 2. Utilitaires de date
# --------------------------------------------------------------------------
JOURS_FR = ["lundi", "mardi", "mercredi", "jeudi", "vendredi", "samedi", "dimanche"]


def iso_dow(col):
    """Jour ISO : 1 = lundi ... 7 = dimanche (dayofweek Spark : 1 = dimanche)."""
    return (((F.dayofweek(col) + 5) % 7) + 1).cast("int")


def time_key(ts_col):
    """Clé de dim_temps : AAAAMMJJHH (granularité horaire), ex. 2025030508."""
    return (
        F.year(ts_col).cast("long") * 1000000
        + F.month(ts_col).cast("long") * 10000
        + F.dayofmonth(ts_col).cast("long") * 100
        + F.hour(ts_col).cast("long")
    ).cast("int")


# --------------------------------------------------------------------------
# 3. Bronze -> silver : règles de qualité et quarantaine
# --------------------------------------------------------------------------
@dataclass(frozen=True)
class RuleConfig:
    """Seuils des règles. À confirmer avec le profilage de Dieynaba
    (docs/data_profile.md) ; modifiables sans toucher au code des règles."""
    min_duration_s: int = 60
    max_duration_s: int = 6 * 3600
    max_distance_mi: float = 100.0
    max_speed_mph: float = 100.0


NON_NYC_ZONES = (264, 265)  # « Unknown » et « N/A » dans la table des zones TLC

SILVER_COLUMNS = [
    "trip_key", "vendor_id", "pickup_ts", "dropoff_ts", "duration_s",
    "passenger_count", "trip_distance_mi", "ratecode_id", "store_and_fwd_flag",
    "pu_location_id", "do_location_id", "payment_type", "fare_amount", "extra",
    "mta_tax", "tip_amount", "tolls_amount", "improvement_surcharge",
    "total_amount", "congestion_surcharge", "airport_fee", "cbd_congestion_fee",
    "source_month", "_source_file", "_ingest_date",
]

# Ordre = priorité : une ligne reçoit le motif de la PREMIÈRE règle qu'elle viole.
RULE_ORDER = [
    "horodatage_manquant",
    "duree_nulle_ou_negative",
    "duree_trop_courte",
    "duree_trop_longue",
    "date_hors_mois",
    "zone_depart_inconnue",
    "zone_arrivee_inconnue",
    "zone_depart_hors_nyc",
    "montant_manquant_ou_negatif",
    "distance_invalide",
    "vitesse_aberrante",
    "doublon",  # appliquée en dernier, sur les lignes déjà valides
]

FEE_COLUMNS = [
    "extra", "mta_tax", "tip_amount", "tolls_amount", "improvement_surcharge",
    "congestion_surcharge", "airport_fee", "cbd_congestion_fee",
]


def to_silver_shape(bronze: DataFrame, month_start: date) -> DataFrame:
    """Renomme, impute les valeurs manquantes, calcule durée et clé de course.

    Valeurs manquantes (documentées dans le rapport, chapitre 7) :
      * frais optionnels (pourboire, péages, congestion, aéroport...) : NULL -> 0.0
      * ratecode NULL -> 99 (code « inconnu » TLC)
      * payment_type NULL ou hors 0..6 -> 5 (« inconnu »)
      * store_and_fwd_flag NULL -> 'N' ; valeurs en majuscules, sans espaces
      * passenger_count NULL : conservé NULL (on n'invente pas une valeur)
    """
    df = bronze.select(
        F.col("vendorid").alias("vendor_id"),
        F.col("tpep_pickup_datetime").alias("pickup_ts"),
        F.col("tpep_dropoff_datetime").alias("dropoff_ts"),
        F.col("passenger_count"),
        F.col("trip_distance").alias("trip_distance_mi"),
        F.col("ratecodeid").alias("ratecode_id"),
        F.col("store_and_fwd_flag"),
        F.col("pulocationid").alias("pu_location_id"),
        F.col("dolocationid").alias("do_location_id"),
        F.col("payment_type"),
        F.col("fare_amount"),
        *[F.col(c) for c in FEE_COLUMNS],
        F.col("total_amount"),
        F.col("_source_file"),
        F.col("_ingest_date"),
    )
    for c in FEE_COLUMNS:
        df = df.withColumn(c, F.coalesce(F.col(c), F.lit(0.0)))
    df = (
        df.withColumn("ratecode_id", F.coalesce("ratecode_id", F.lit(99)))
        .withColumn(
            "payment_type",
            F.when(F.col("payment_type").isin(0, 1, 2, 3, 4, 5, 6), F.col("payment_type"))
            .otherwise(F.lit(5)),
        )
        .withColumn(
            "store_and_fwd_flag",
            F.coalesce(F.upper(F.trim("store_and_fwd_flag")), F.lit("N")),
        )
        .withColumn("source_month", F.lit(month_start).cast("date"))
        .withColumn(
            "duration_s", F.col("dropoff_ts").cast("long") - F.col("pickup_ts").cast("long")
        )
    )
    key_parts = [
        "vendor_id", "pickup_ts", "dropoff_ts", "pu_location_id", "do_location_id",
        "passenger_count", "trip_distance_mi", "ratecode_id", "payment_type",
        "fare_amount", "tip_amount", "tolls_amount", "total_amount",
    ]
    df = df.withColumn(
        "trip_key",
        F.sha2(F.concat_ws("|", *[F.col(c).cast("string") for c in key_parts]), 256),
    )
    return df


def _rule_conditions(month_start: date, valid_zone_ids, cfg: RuleConfig) -> dict:
    nxt = (month_start + timedelta(days=32)).replace(day=1)
    lo = F.lit(month_start).cast("timestamp")
    hi = F.lit(nxt).cast("timestamp")
    dur, dist = F.col("duration_s"), F.col("trip_distance_mi")
    pu, do = F.col("pu_location_id"), F.col("do_location_id")
    return {
        "horodatage_manquant": F.col("pickup_ts").isNull() | F.col("dropoff_ts").isNull(),
        "duree_nulle_ou_negative": dur <= 0,
        "duree_trop_courte": dur < cfg.min_duration_s,
        "duree_trop_longue": dur > cfg.max_duration_s,
        "date_hors_mois": ~((F.col("pickup_ts") >= lo) & (F.col("pickup_ts") < hi)),
        "zone_depart_inconnue": pu.isNull() | ~pu.isin(*valid_zone_ids),
        "zone_arrivee_inconnue": do.isNull() | ~do.isin(*valid_zone_ids),
        "zone_depart_hors_nyc": pu.isin(*NON_NYC_ZONES),
        "montant_manquant_ou_negatif": (
            F.col("total_amount").isNull() | F.col("fare_amount").isNull()
            | (F.col("total_amount") < 0) | (F.col("fare_amount") < 0)
        ),
        "distance_invalide": dist.isNull() | (dist < 0) | (dist > cfg.max_distance_mi),
        "vitesse_aberrante": (dist > 0) & (dist / (dur / 3600.0) > cfg.max_speed_mph),
    }


def flag_rows(
    bronze: DataFrame, month_start: date, valid_zone_ids, cfg: RuleConfig = RuleConfig()
) -> DataFrame:
    """Retourne toutes les courses avec une colonne `motif_rejet` :
    NULL si la course est conservée, sinon le motif de la première règle violée
    (doublons compris)."""
    base = to_silver_shape(bronze, month_start)
    conds = _rule_conditions(month_start, list(valid_zone_ids), cfg)
    # Une condition NULL (donnée manquante) ne doit pas masquer les règles suivantes.
    motif = F.coalesce(
        *[F.when(F.coalesce(conds[m], F.lit(False)), F.lit(m)) for m in RULE_ORDER[:-1]]
    )
    flagged = base.withColumn("motif_rejet", motif)
    # Doublons : on ne numérote que les lignes valides (partition séparée).
    w = Window.partitionBy("trip_key", F.col("motif_rejet").isNull()).orderBy(
        "_source_file", "pickup_ts"
    )
    flagged = flagged.withColumn("_rn", F.row_number().over(w))
    flagged = flagged.withColumn(
        "motif_rejet",
        F.coalesce(F.col("motif_rejet"), F.when(F.col("_rn") > 1, F.lit("doublon"))),
    ).drop("_rn")
    return flagged


def split_valid_rejected(flagged: DataFrame) -> tuple[DataFrame, DataFrame]:
    """(silver, quarantaine). La quarantaine garde le motif de rejet."""
    valid = flagged.filter(F.col("motif_rejet").isNull()).select(*SILVER_COLUMNS)
    rejected = flagged.filter(F.col("motif_rejet").isNotNull()).select(
        *SILVER_COLUMNS, "motif_rejet"
    )
    return valid, rejected


def rules_report(flagged: DataFrame) -> list[dict]:
    """Une ligne par règle, dans l'ordre : rejetés et lignes conservées
    cumulées (la donnée du graphique « sur 100 courses brutes » du rapport)."""
    counts = {
        r["motif_rejet"]: r["n"]
        for r in flagged.groupBy("motif_rejet").agg(F.count("*").alias("n")).collect()
    }
    total = sum(counts.values())
    kept, report = total, []
    for i, motif in enumerate(RULE_ORDER, start=1):
        rej = counts.get(motif, 0)
        kept -= rej
        report.append({
            "ordre": i, "motif_rejet": motif, "rejetes": rej, "conserves_apres": kept,
            "pct_conserve": round(100.0 * kept / total, 3) if total else None,
            "total_brut": total,
        })
    return report


# --------------------------------------------------------------------------
# 4. Silver -> gold : schéma en étoile
# --------------------------------------------------------------------------
PAIEMENTS = [
    (0, "Flex Fare"), (1, "Carte bancaire"), (2, "Espèces"), (3, "Gratuit"),
    (4, "Litige"), (5, "Inconnu"), (6, "Course annulée"),
]


def build_dim_paiement(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(PAIEMENTS, "id_paiement INT, libelle STRING")


def build_dim_zone(zones: DataFrame) -> DataFrame:
    def clean(c):
        t = F.trim(F.col(c))
        return F.when(F.col(c).isNull() | (t == "") | (F.upper(t) == "N/A"), F.lit("Inconnu")).otherwise(t)

    return zones.select(
        F.col("location_id").alias("id_zone"),
        clean("borough").alias("arrondissement"),
        clean("zone").alias("zone"),
        clean("service_zone").alias("zone_service"),
    ).dropDuplicates(["id_zone"])


def build_dim_temps(spark: SparkSession, start: date, end: date) -> DataFrame:
    """Une ligne par heure entre `start` et `end` inclus (granularité horaire)."""
    days = spark.range(1).select(
        F.explode(
            F.sequence(F.lit(start).cast("date"), F.lit(end).cast("date"), F.expr("interval 1 day"))
        ).alias("date")
    )
    hours = spark.range(24).select(F.col("id").cast("int").alias("heure"))
    df = days.crossJoin(hours).withColumn(
        "ts", F.col("date").cast("timestamp") + F.expr("make_interval(0,0,0,0,heure,0,0)")
    )
    noms = F.array(*[F.lit(n) for n in JOURS_FR])
    dow = iso_dow(F.col("date"))
    return df.select(
        time_key(F.col("ts")).alias("id_temps"),
        F.col("date"),
        F.year("date").alias("annee"),
        F.month("date").alias("mois"),
        F.dayofmonth("date").alias("jour"),
        F.col("heure"),
        dow.alias("jour_semaine"),
        F.element_at(noms, dow).alias("nom_jour_semaine"),
        (dow >= 6).alias("est_weekend"),
        F.trunc("date", "month").alias("mois_debut"),
    )


def build_fait_course(silver: DataFrame) -> DataFrame:
    dur_h = F.col("duration_s") / 3600.0
    return silver.select(
        F.col("trip_key"),
        time_key(F.col("pickup_ts")).alias("id_temps_depart"),
        F.col("pu_location_id").alias("id_zone_depart"),
        F.col("do_location_id").alias("id_zone_arrivee"),
        F.col("payment_type").alias("id_paiement"),
        F.col("pickup_ts"),
        F.col("dropoff_ts"),
        F.col("duration_s").cast("int").alias("duree_s"),
        F.col("trip_distance_mi").alias("distance_mi"),
        F.col("total_amount").alias("montant_total"),
        F.col("fare_amount").alias("tarif_base"),
        F.col("tip_amount").alias("pourboire"),
        # Colonne utilisée pour la démonstration d'évolution de schéma : absente
        # du DDL initial, elle est ignorée tant que la table ne la contient pas.
        F.when(F.col("fare_amount") > 0, F.col("tip_amount") / F.col("fare_amount")).alias("pourboire_pct"),
        F.when((F.col("trip_distance_mi") > 0) & (F.col("duration_s") > 0),
               F.col("trip_distance_mi") / dur_h).alias("vitesse_mph"),
        F.col("passenger_count").alias("passagers"),
        F.col("source_month"),
    )


def count_orphans(fait: DataFrame, dim_temps: DataFrame, dim_zone: DataFrame, dim_paiement: DataFrame) -> dict:
    """Nombre de lignes du fait sans correspondance dans chaque dimension
    (doit valoir 0 partout : critère « aucune clé orpheline »)."""
    def orphans(key, dim, dim_key):
        return fait.join(dim.select(F.col(dim_key).alias("_k")), fait[key] == F.col("_k"), "left_anti").count()

    return {
        "id_temps_depart": orphans("id_temps_depart", dim_temps, "id_temps"),
        "id_zone_depart": orphans("id_zone_depart", dim_zone, "id_zone"),
        "id_zone_arrivee": orphans("id_zone_arrivee", dim_zone, "id_zone"),
        "id_paiement": orphans("id_paiement", dim_paiement, "id_paiement"),
    }


# --------------------------------------------------------------------------
# 5. Tables de référence (lues par le streaming) et indicateurs batch
# --------------------------------------------------------------------------
def build_ref_historique_demande(
    spark: SparkSession, fait: DataFrame, dim_zone: DataFrame, start: date, end: date
) -> DataFrame:
    """Moyenne des courses par (zone de départ, jour ISO, heure).

    Les jours SANS course comptent pour 0 : on croise le calendrier complet
    [start, end] x 24 heures x toutes les zones de départ possibles, puis on
    joint les comptages réels. Sans ce croisement la moyenne ne porterait que
    sur les jours d'activité et serait trop haute pour les zones calmes.
    """
    zones = dim_zone.filter(~F.col("id_zone").isin(*NON_NYC_ZONES)).select(
        F.col("id_zone").alias("pu_location_id")
    )
    days = spark.range(1).select(
        F.explode(
            F.sequence(F.lit(start).cast("date"), F.lit(end).cast("date"), F.expr("interval 1 day"))
        ).alias("date")
    )
    hours = spark.range(24).select(F.col("id").cast("int").alias("heure"))
    calendar = days.crossJoin(hours).crossJoin(zones)

    counts = (
        fait.select(
            F.col("id_zone_depart").alias("pu_location_id"),
            F.to_date("pickup_ts").alias("date"),
            F.hour("pickup_ts").alias("heure"),
        )
        .groupBy("pu_location_id", "date", "heure")
        .agg(F.count("*").alias("nb"))
    )
    full = (
        calendar.join(counts, ["pu_location_id", "date", "heure"], "left")
        .withColumn("nb", F.coalesce("nb", F.lit(0)))
        .withColumn("jour_semaine", iso_dow(F.col("date")))
    )
    return full.groupBy("pu_location_id", "jour_semaine", "heure").agg(
        F.avg("nb").alias("moyenne_courses"),
        F.stddev_pop("nb").alias("ecart_type_courses"),
        F.sum("nb").cast("long").alias("total_courses"),
        F.count("*").cast("int").alias("nb_jours"),
    )


def build_ref_duree_mediane_zone(fait: DataFrame) -> DataFrame:
    return fait.groupBy(F.col("id_zone_depart").alias("pu_location_id")).agg(
        F.percentile_approx("duree_s", 0.5, 10000).cast("double").alias("mediane_duree_s"),
        F.count("*").alias("nb_courses"),
    )


def build_agg_profil_demande(ref_hist: DataFrame) -> DataFrame:
    """Indicateur 6 : profil par zone ; zone_id = 0 = ensemble du réseau
    (carte de chaleur globale 7 jours x 24 heures)."""
    par_zone = ref_hist.select(
        F.col("pu_location_id").alias("zone_id"), "jour_semaine", "heure",
        "moyenne_courses", "total_courses", "nb_jours",
    )
    reseau = ref_hist.groupBy("jour_semaine", "heure").agg(
        F.sum("moyenne_courses").alias("moyenne_courses"),
        F.sum("total_courses").alias("total_courses"),
        F.max("nb_jours").alias("nb_jours"),
    ).withColumn("zone_id", F.lit(0)).select(*par_zone.columns)
    return par_zone.unionByName(reseau)


def build_agg_top_zones_mois(fait: DataFrame, dim_zone: DataFrame, top_n: int = 10) -> DataFrame:
    """Indicateur 7 : top N des zones de départ par mois."""
    par_mois = fait.groupBy(
        F.col("source_month").alias("mois"), F.col("id_zone_depart").alias("zone_id")
    ).agg(F.count("*").alias("nb_courses"))
    w = Window.partitionBy("mois").orderBy(F.col("nb_courses").desc(), F.col("zone_id"))
    ranked = par_mois.withColumn("rang", F.row_number().over(w)).filter(F.col("rang") <= top_n)
    return ranked.join(
        dim_zone.select(F.col("id_zone").alias("zone_id"), "zone", "arrondissement"), "zone_id", "left"
    ).select("mois", "rang", "zone_id", "zone", "arrondissement", "nb_courses")


def build_agg_vitesse_zone_heure(fait: DataFrame) -> DataFrame:
    """Indicateur 8 : vitesse moyenne PONDÉRÉE = somme des distances / somme
    des durées (et non la moyenne des vitesses, faussée par les courses courtes)."""
    valid = fait.filter((F.col("distance_mi") > 0) & (F.col("duree_s") > 0))
    return valid.groupBy(
        F.col("id_zone_depart").alias("zone_id"), F.hour("pickup_ts").alias("heure")
    ).agg(
        (F.sum("distance_mi") / (F.sum("duree_s") / 3600.0)).alias("vitesse_moyenne_mph"),
        F.count("*").alias("nb_courses"),
    )
