from datetime import datetime

import pytest
from pyspark.sql import SparkSession

from src.pipeline import align_schema, clean, enrich


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.appName("b142-tests").master("local[1]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.python.use.daemon", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


def trip(**overrides):
    row = {
        "VendorID": 1,
        "tpep_pickup_datetime": datetime(2024, 1, 15, 18, 0),
        "tpep_dropoff_datetime": datetime(2024, 1, 15, 18, 20),
        "passenger_count": 1.0,
        "trip_distance": 3.0,
        "RatecodeID": 1.0,
        "store_and_fwd_flag": "N",
        "PULocationID": 132,
        "DOLocationID": 161,
        "payment_type": 1,
        "fare_amount": 15.0,
        "extra": 1.0,
        "mta_tax": 0.5,
        "tip_amount": 3.0,
        "tolls_amount": 0.0,
        "improvement_surcharge": 1.0,
        "total_amount": 20.5,
        "congestion_surcharge": 2.5,
        "airport_fee": 1.25,
    }
    row.update(overrides)
    return row


def test_cleaning_removes_bad_rows_and_duplicates(spark):
    rows = [
        trip(),
        trip(),  # exact duplicate
        trip(trip_distance=-2.0),  # implausible distance
        trip(total_amount=-5.0),  # negative money
        trip(tpep_pickup_datetime=datetime(2009, 1, 1)),  # out of period
        trip(passenger_count=None, fare_amount=16.0, total_amount=21.5),  # kept
    ]
    cleaned = clean(align_schema(spark.createDataFrame(rows)))
    assert cleaned.count() == 2


def test_schema_alignment_adds_missing_column(spark):
    rows = [trip()]
    df = spark.createDataFrame(rows).drop("airport_fee")
    aligned = align_schema(df)
    assert "airport_fee" in aligned.columns
    assert aligned.collect()[0]["airport_fee"] is None


def test_enrich_joins_zones_and_features(spark):
    zones = spark.createDataFrame(
        [(132, "Queens", "JFK Airport", "Airports"),
         (161, "Manhattan", "Midtown Center", "Yellow Zone")],
        ["location_id", "borough", "zone", "service_zone"],
    )
    enriched = enrich(clean(align_schema(spark.createDataFrame([trip()]))), zones)
    row = enriched.collect()[0]
    assert row["pickup_zone"] == "JFK Airport"
    assert row["dropoff_borough"] == "Manhattan"
    assert row["is_airport_trip"] is True
    assert row["trip_duration_minutes"] == 20.0
    assert row["tip_percentage_of_fare"] == 20.0
    assert row["payment_type_name"] == "Credit card"
    assert row["pickup_hour"] == 18


def test_spark_sql_analytics(spark):
    zones = spark.createDataFrame(
        [(132, "Queens", "JFK Airport", "Airports"),
         (161, "Manhattan", "Midtown Center", "Yellow Zone")],
        ["location_id", "borough", "zone", "service_zone"],
    )
    rows = [trip(), trip(fare_amount=30.0, total_amount=35.5)]
    enriched = enrich(clean(align_schema(spark.createDataFrame(rows))), zones)
    enriched.createOrReplaceTempView("trips_test")
    result = spark.sql(
        "SELECT pickup_borough, COUNT(*) AS trips, ROUND(AVG(total_amount), 2) AS avg_total "
        "FROM trips_test GROUP BY pickup_borough"
    ).collect()
    assert result[0]["pickup_borough"] == "Queens"
    assert result[0]["trips"] == 2
    assert result[0]["avg_total"] == 28.0
