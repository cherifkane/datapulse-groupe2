"""Les mois TLC diffèrent par la casse, le type et les colonnes présentes."""
from transforms import TRIP_COLUMNS, normalize_trip_columns, normalize_zone_columns


def test_casse_type_nan_et_colonne_absente(spark):
    # Fichier « ancien » : Airport_fee en casse mixte, passenger_count décimal
    # avec NaN, et pas de cbd_congestion_fee.
    df = spark.sql(
        "SELECT 1 AS VendorID, CAST(2.0 AS DOUBLE) AS passenger_count, "
        "CAST('NaN' AS DOUBLE) AS tip_amount, CAST(1.25 AS DOUBLE) AS Airport_fee"
    )
    out = normalize_trip_columns(df)
    assert out.columns == [n for n, _ in TRIP_COLUMNS]
    r = out.collect()[0]
    assert r["vendorid"] == 1 and r["passenger_count"] == 2
    assert r["tip_amount"] is None          # NaN -> NULL (et non 0)
    assert r["airport_fee"] == 1.25
    assert r["cbd_congestion_fee"] is None  # colonne absente -> NULL
    types = dict(out.dtypes)
    assert types["passenger_count"] == "int" and types["tpep_pickup_datetime"] == "timestamp"


def test_table_des_zones(spark):
    df = spark.createDataFrame([(1, "EWR", "Newark Airport", "EWR")], "LocationID INT, Borough STRING, Zone STRING, service_zone STRING")
    assert normalize_zone_columns(df).columns == ["location_id", "borough", "zone", "service_zone"]
