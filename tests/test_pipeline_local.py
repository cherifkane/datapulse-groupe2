"""Chaîne complète bronze -> silver -> gold sur de VRAIS fichiers Parquet locaux,
avec les écarts de schéma entre mois (casse, type, colonne en plus) et sans Iceberg."""
import os
from datetime import date, datetime

from conftest import MONTH
from pyspark.sql import functions as F
from transforms import (
    build_dim_paiement, build_dim_temps, build_dim_zone, build_fait_course,
    count_orphans, flag_rows, split_valid_rejected,
)

import bronze_load  # spark/batch est dans sys.path (conftest)


def test_du_parquet_au_gold(spark, tmp_path):
    # Fichier de mars 2025 : noms TLC d'origine (casse mixte), passenger_count décimal.
    d = tmp_path / "yellow_trips" / "date=2025-03-01"
    d.mkdir(parents=True)
    rows = [
        (1, datetime(2025, 3, 5, 8, 10), datetime(2025, 3, 5, 8, 25), 1.0, 2.5, 1, "N", 161, 237, 1, 14.0, 0.0, 0.5, 3.0, 0.0, 1.0, 18.5, 2.5, 0.0, 0.0),
        (1, datetime(2025, 3, 5, 9, 0), datetime(2025, 3, 5, 9, 20), 2.0, 3.1, 1, "N", 132, 48, 2, 17.0, 0.0, 0.5, 0.0, 0.0, 1.0, 21.0, 2.5, 1.75, 0.0),
        (1, datetime(2025, 3, 5, 9, 0), datetime(2025, 3, 5, 8, 0), 1.0, 1.0, 1, "N", 132, 48, 2, 7.0, 0.0, 0.5, 0.0, 0.0, 1.0, 9.0, 2.5, 0.0, 0.0),  # durée négative
    ]
    schema = ("VendorID INT, tpep_pickup_datetime TIMESTAMP, tpep_dropoff_datetime TIMESTAMP, passenger_count DOUBLE, "
              "trip_distance DOUBLE, RatecodeID INT, store_and_fwd_flag STRING, PULocationID INT, DOLocationID INT, "
              "payment_type INT, fare_amount DOUBLE, extra DOUBLE, mta_tax DOUBLE, tip_amount DOUBLE, tolls_amount DOUBLE, "
              "improvement_surcharge DOUBLE, total_amount DOUBLE, congestion_surcharge DOUBLE, Airport_fee DOUBLE, cbd_congestion_fee DOUBLE")
    spark.createDataFrame(rows, schema).write.mode("overwrite").parquet(str(d))

    bronze = bronze_load.read_trips(spark, str(tmp_path), MONTH)
    assert bronze.count() == 3
    assert bronze.select("_source_file").first()[0].endswith(".parquet")

    flagged = flag_rows(bronze, MONTH, list(range(1, 266)))
    silver, quarantine = split_valid_rejected(flagged)
    assert silver.count() == 2 and quarantine.collect()[0]["motif_rejet"] == "duree_nulle_ou_negative"

    zones = spark.createDataFrame([(i, "Manhattan", f"Z{i}", "Boro Zone") for i in range(1, 266)],
                                  "location_id INT, borough STRING, zone STRING, service_zone STRING")
    fait = build_fait_course(silver)
    o = count_orphans(fait, build_dim_temps(spark, date(2025, 3, 1), date(2025, 3, 31)), build_dim_zone(zones), build_dim_paiement(spark))
    assert fait.count() == 2 and sum(o.values()) == 0
    assert fait.filter(F.col("id_temps_depart") == 2025030509).count() == 1


def test_lecture_des_zones_garde_le_dernier_depot(spark, tmp_path):
    for dep, nom in (("2025-01-01", "Ancienne"), ("2025-03-01", "Récente")):
        d = tmp_path / "taxi_zones" / f"date={dep}"
        d.mkdir(parents=True)
        (d / "taxi_zone_lookup.csv").write_text(f"LocationID,Borough,Zone,service_zone\n1,EWR,{nom},EWR\n", encoding="utf-8")
    z = bronze_load.read_zones(spark, str(tmp_path)).collect()
    assert len(z) == 1 and z[0]["zone"] == "Récente" and z[0]["_ingest_date"] == date(2025, 3, 1)
    assert os.path.basename(z[0]["_source_file"]) == "taxi_zone_lookup.csv"
