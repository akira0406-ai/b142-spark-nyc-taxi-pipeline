"""B142 Data Integration: NYC Yellow Taxi Spark ETL pipeline.

Extract: three monthly TLC Parquet files + taxi zone lookup CSV.
Transform: schema alignment (unionByName), documented cleaning rules,
zone integration joins, derived features. Load: curated Parquet
partitioned by month, plus Spark SQL analytics saved as CSV.
"""
import json
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.config import CURATED_DIR, DATA_DIR, MONTHS, RESULTS_DIR, ROOT

EXPECTED_COLUMNS = [
    "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
    "passenger_count", "trip_distance", "RatecodeID", "store_and_fwd_flag",
    "PULocationID", "DOLocationID", "payment_type", "fare_amount", "extra",
    "mta_tax", "tip_amount", "tolls_amount", "improvement_surcharge",
    "total_amount", "congestion_surcharge", "airport_fee",
]


def get_spark(app_name="b142-nyc-taxi-pipeline"):
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", "3g")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.sql.session.timeZone", "America/New_York")
        # Daemon workers can fail to launch in restricted environments.
        .config("spark.python.use.daemon", "false")
        # Keep shuffle/cache spill inside the project, not a small /tmp.
        .config("spark.local.dir", str(ROOT / ".spark-local"))
        .getOrCreate()
    )


def align_schema(df: DataFrame) -> DataFrame:
    """Add any missing expected column as null and cast to canonical types.

    Monthly TLC files can differ (e.g. airport_fee appeared later, and
    passenger_count/RatecodeID arrive as double). Aligning before the
    union is the schema-integration step.
    """
    for column in EXPECTED_COLUMNS:
        if column not in df.columns:
            df = df.withColumn(column, F.lit(None))
    return df.select(
        F.col("VendorID").cast("int").alias("vendor_id"),
        F.col("tpep_pickup_datetime").cast("timestamp").alias("pickup_datetime"),
        F.col("tpep_dropoff_datetime").cast("timestamp").alias("dropoff_datetime"),
        F.col("passenger_count").cast("int").alias("passenger_count"),
        F.col("trip_distance").cast("double").alias("trip_distance_miles"),
        F.col("RatecodeID").cast("int").alias("rate_code_id"),
        F.col("store_and_fwd_flag").cast("string").alias("store_and_fwd_flag"),
        F.col("PULocationID").cast("int").alias("pickup_location_id"),
        F.col("DOLocationID").cast("int").alias("dropoff_location_id"),
        F.col("payment_type").cast("int").alias("payment_type"),
        F.col("fare_amount").cast("double").alias("fare_amount"),
        F.col("extra").cast("double").alias("extra"),
        F.col("mta_tax").cast("double").alias("mta_tax"),
        F.col("tip_amount").cast("double").alias("tip_amount"),
        F.col("tolls_amount").cast("double").alias("tolls_amount"),
        F.col("improvement_surcharge").cast("double").alias("improvement_surcharge"),
        F.col("total_amount").cast("double").alias("total_amount"),
        F.col("congestion_surcharge").cast("double").alias("congestion_surcharge"),
        F.col("airport_fee").cast("double").alias("airport_fee"),
    )


def load_raw_trips(spark: SparkSession) -> DataFrame:
    frames = []
    for month in MONTHS:
        path = DATA_DIR / f"yellow_tripdata_{month}.parquet"
        frame = align_schema(spark.read.parquet(str(path)))
        frames.append(frame.withColumn("source_month", F.lit(month)))
    combined = frames[0]
    for frame in frames[1:]:
        combined = combined.unionByName(frame, allowMissingColumns=True)
    return combined


def load_zones(spark: SparkSession) -> DataFrame:
    return (
        spark.read.option("header", True).csv(str(DATA_DIR / "taxi_zone_lookup.csv"))
        .select(
            F.col("LocationID").cast("int").alias("location_id"),
            F.col("Borough").alias("borough"),
            F.col("Zone").alias("zone"),
            F.col("service_zone").alias("service_zone"),
        )
        .dropDuplicates(["location_id"])
    )


# Documented cleaning rules. Each rule is named so data-quality counts
# can be reported rule by rule instead of as one unexplained drop.
CLEANING_RULES = {
    "missing_key_fields": "pickup/dropoff time and both location IDs present",
    "pickup_in_period": "pickup between 2024-01-01 and 2024-04-01 (files contain stray out-of-period rows)",
    "positive_duration": "dropoff after pickup, duration at most 180 minutes",
    "plausible_distance": "0 < trip_distance <= 100 miles",
    "plausible_passengers": "passenger_count between 1 and 6 when present",
    "non_negative_money": "fare_amount >= 0, tip_amount >= 0, total_amount > 0",
    "known_payment_type": "payment_type between 0 and 6 (0 = flex fare in TLC dictionary)",
}


def quality_counts(df: DataFrame) -> dict:
    """Count rows failing each rule in one aggregation pass."""
    duration_min = (F.unix_timestamp("dropoff_datetime") - F.unix_timestamp("pickup_datetime")) / 60
    checks = {
        "missing_key_fields": F.col("pickup_datetime").isNull() | F.col("dropoff_datetime").isNull()
        | F.col("pickup_location_id").isNull() | F.col("dropoff_location_id").isNull(),
        "pickup_in_period": ~F.col("pickup_datetime").between("2024-01-01", "2024-04-01"),
        "positive_duration": (duration_min <= 0) | (duration_min > 180),
        "plausible_distance": (F.col("trip_distance_miles") <= 0) | (F.col("trip_distance_miles") > 100),
        "plausible_passengers": F.col("passenger_count").isNotNull()
        & ~F.col("passenger_count").between(1, 6),
        "non_negative_money": (F.col("fare_amount") < 0) | (F.col("tip_amount") < 0)
        | (F.col("total_amount") <= 0),
        "known_payment_type": ~F.col("payment_type").between(0, 6),
        "missing_passenger_count": F.col("passenger_count").isNull(),
        "missing_rate_code": F.col("rate_code_id").isNull(),
    }
    row = df.agg(
        F.count("*").alias("raw_rows"),
        *[F.sum(F.when(cond, 1).otherwise(0)).alias(name) for name, cond in checks.items()],
    ).collect()[0]
    return {key: int(row[key]) for key in row.asDict()}


def clean(df: DataFrame) -> DataFrame:
    duration_min = (F.unix_timestamp("dropoff_datetime") - F.unix_timestamp("pickup_datetime")) / 60
    cleaned = df.filter(
        F.col("pickup_datetime").isNotNull() & F.col("dropoff_datetime").isNotNull()
        & F.col("pickup_location_id").isNotNull() & F.col("dropoff_location_id").isNotNull()
        & F.col("pickup_datetime").between("2024-01-01", "2024-04-01")
        & (duration_min > 0) & (duration_min <= 180)
        & (F.col("trip_distance_miles") > 0) & (F.col("trip_distance_miles") <= 100)
        & (F.col("passenger_count").isNull() | F.col("passenger_count").between(1, 6))
        & (F.col("fare_amount") >= 0) & (F.col("tip_amount") >= 0) & (F.col("total_amount") > 0)
        & F.col("payment_type").between(0, 6)
    )
    # Exact duplicate trip records carry no information; drop them.
    cleaned = cleaned.dropDuplicates(
        ["pickup_datetime", "dropoff_datetime", "pickup_location_id",
         "dropoff_location_id", "fare_amount", "total_amount", "trip_distance_miles"]
    )
    # Missing passenger_count / rate_code are kept as null (counted in the
    # quality report) rather than invented; money nulls become 0 only for
    # optional surcharge fields where absence means not charged.
    return cleaned.fillna(
        {"extra": 0.0, "mta_tax": 0.0, "tolls_amount": 0.0,
         "improvement_surcharge": 0.0, "congestion_surcharge": 0.0, "airport_fee": 0.0}
    )


def enrich(df: DataFrame, zones: DataFrame) -> DataFrame:
    """Integrate zone names/boroughs and derive analysis features."""
    pickup_zones = zones.select(
        F.col("location_id").alias("pickup_location_id"),
        F.col("borough").alias("pickup_borough"),
        F.col("zone").alias("pickup_zone"),
        F.col("service_zone").alias("pickup_service_zone"),
    )
    dropoff_zones = zones.select(
        F.col("location_id").alias("dropoff_location_id"),
        F.col("borough").alias("dropoff_borough"),
        F.col("zone").alias("dropoff_zone"),
        F.col("service_zone").alias("dropoff_service_zone"),
    )
    joined = df.join(pickup_zones, "pickup_location_id", "left").join(
        dropoff_zones, "dropoff_location_id", "left"
    )
    duration_min = (F.unix_timestamp("dropoff_datetime") - F.unix_timestamp("pickup_datetime")) / 60
    return joined.withColumns({
        "pickup_date": F.to_date("pickup_datetime"),
        "pickup_month": F.date_format("pickup_datetime", "yyyy-MM"),
        "pickup_hour": F.hour("pickup_datetime"),
        "pickup_day_of_week": F.date_format("pickup_datetime", "EEEE"),
        "is_weekend": F.dayofweek("pickup_datetime").isin(1, 7),
        "trip_duration_minutes": F.round(duration_min, 2),
        "average_speed_mph": F.round(F.col("trip_distance_miles") / (duration_min / 60), 2),
        "tip_percentage_of_fare": F.when(
            F.col("fare_amount") > 0,
            F.round(F.col("tip_amount") / F.col("fare_amount") * 100, 2),
        ),
        "is_airport_trip": (F.col("pickup_service_zone") == "Airports")
        | (F.col("dropoff_service_zone") == "Airports"),
        "payment_type_name": F.when(F.col("payment_type") == 0, "Flex fare")
        .when(F.col("payment_type") == 1, "Credit card")
        .when(F.col("payment_type") == 2, "Cash")
        .when(F.col("payment_type") == 3, "No charge")
        .when(F.col("payment_type") == 4, "Dispute")
        .when(F.col("payment_type") == 5, "Unknown")
        .otherwise("Voided"),
    })


ANALYTICS_QUERIES = {
    "monthly_summary": """
        SELECT pickup_month, COUNT(*) AS trips,
               ROUND(SUM(total_amount), 2) AS revenue,
               ROUND(AVG(total_amount), 2) AS avg_total,
               ROUND(AVG(trip_distance_miles), 2) AS avg_miles,
               ROUND(AVG(trip_duration_minutes), 2) AS avg_minutes,
               ROUND(AVG(tip_percentage_of_fare), 2) AS avg_tip_pct
        FROM trips GROUP BY pickup_month ORDER BY pickup_month
    """,
    "hourly_demand": """
        SELECT pickup_hour, COUNT(*) AS trips,
               ROUND(AVG(total_amount), 2) AS avg_total,
               ROUND(AVG(average_speed_mph), 2) AS avg_speed_mph,
               ROUND(AVG(trip_duration_minutes), 2) AS avg_minutes
        FROM trips GROUP BY pickup_hour ORDER BY pickup_hour
    """,
    "pickup_borough": """
        SELECT pickup_borough, COUNT(*) AS trips,
               ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS share_pct,
               ROUND(AVG(total_amount), 2) AS avg_total,
               ROUND(AVG(tip_percentage_of_fare), 2) AS avg_tip_pct
        FROM trips GROUP BY pickup_borough ORDER BY trips DESC
    """,
    "top_pickup_zones": """
        SELECT pickup_zone, pickup_borough, COUNT(*) AS trips,
               ROUND(AVG(total_amount), 2) AS avg_total,
               ROUND(AVG(tip_percentage_of_fare), 2) AS avg_tip_pct
        FROM trips GROUP BY pickup_zone, pickup_borough
        ORDER BY trips DESC LIMIT 15
    """,
    "top_routes": """
        SELECT pickup_zone, dropoff_zone, COUNT(*) AS trips,
               ROUND(AVG(total_amount), 2) AS avg_total,
               ROUND(AVG(trip_duration_minutes), 2) AS avg_minutes
        FROM trips WHERE pickup_zone <> dropoff_zone
        GROUP BY pickup_zone, dropoff_zone ORDER BY trips DESC LIMIT 15
    """,
    "payment_types": """
        SELECT payment_type_name, COUNT(*) AS trips,
               ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS share_pct,
               ROUND(AVG(total_amount), 2) AS avg_total,
               ROUND(AVG(tip_amount), 2) AS avg_tip_recorded
        FROM trips GROUP BY payment_type_name ORDER BY trips DESC
    """,
    "airport_vs_other": """
        SELECT is_airport_trip, COUNT(*) AS trips,
               ROUND(AVG(total_amount), 2) AS avg_total,
               ROUND(AVG(trip_distance_miles), 2) AS avg_miles,
               ROUND(AVG(tip_percentage_of_fare), 2) AS avg_tip_pct
        FROM trips GROUP BY is_airport_trip ORDER BY is_airport_trip
    """,
    "weekend_vs_weekday": """
        SELECT is_weekend, COUNT(*) AS trips,
               ROUND(AVG(total_amount), 2) AS avg_total,
               ROUND(AVG(trip_distance_miles), 2) AS avg_miles,
               ROUND(AVG(average_speed_mph), 2) AS avg_speed_mph
        FROM trips GROUP BY is_weekend ORDER BY is_weekend
    """,
    "fare_statistics": """
        SELECT COUNT(*) AS trips,
               ROUND(AVG(fare_amount), 2) AS mean_fare,
               ROUND(percentile_approx(fare_amount, 0.5), 2) AS median_fare,
               ROUND(percentile_approx(fare_amount, 0.9), 2) AS p90_fare,
               ROUND(AVG(trip_distance_miles), 2) AS mean_miles,
               ROUND(percentile_approx(trip_distance_miles, 0.5), 2) AS median_miles,
               ROUND(AVG(trip_duration_minutes), 2) AS mean_minutes,
               ROUND(percentile_approx(trip_duration_minutes, 0.5), 2) AS median_minutes,
               ROUND(SUM(total_amount), 2) AS total_revenue
        FROM trips
    """,
}


def run_analytics(spark: SparkSession, trips: DataFrame) -> dict:
    trips.createOrReplaceTempView("trips")
    outputs = {}
    for name, query in ANALYTICS_QUERIES.items():
        result = spark.sql(query)
        rows = [row.asDict() for row in result.collect()]
        outputs[name] = rows
        print(f"\n== {name} ==")
        result.show(15, truncate=False)
    return outputs


def save_csv(rows: list, path) -> None:
    import csv

    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        path.write_text("")
        return
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def run_pipeline() -> dict:
    started = time.time()
    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        raw = load_raw_trips(spark)
        quality = quality_counts(raw)
        print("Data quality:", json.dumps(quality, indent=2))

        zones = load_zones(spark)
        curated = enrich(clean(raw), zones)

        CURATED_DIR.parent.mkdir(parents=True, exist_ok=True)
        (curated.write.mode("overwrite").partitionBy("pickup_month")
         .parquet(str(CURATED_DIR)))
        print(f"Curated Parquet written to {CURATED_DIR}")

        # Read the curated Parquet back for analytics: this proves the
        # written dataset is usable and avoids caching 9M rows in memory.
        curated = spark.read.parquet(str(CURATED_DIR))
        curated_rows = curated.count()
        unmatched_pickup = curated.filter(F.col("pickup_zone").isNull()).count()
        print(f"Curated rows: {curated_rows:,}  unmatched pickup zones: {unmatched_pickup:,}")

        analytics = run_analytics(spark, curated)
        for name, rows in analytics.items():
            save_csv(rows, RESULTS_DIR / f"{name}.csv")

        metrics = {
            "spark_version": spark.version,
            "months": MONTHS,
            "quality": quality,
            "cleaning_rules": CLEANING_RULES,
            "curated_rows": curated_rows,
            "rows_removed": quality["raw_rows"] - curated_rows,
            "rows_removed_pct": round(
                (quality["raw_rows"] - curated_rows) / quality["raw_rows"] * 100, 3),
            "unmatched_pickup_zone_rows": unmatched_pickup,
            "zone_lookup_rows": zones.count(),
            "runtime_seconds": round(time.time() - started, 1),
        }
        RESULTS_DIR.mkdir(parents=True, exist_ok=True)
        (RESULTS_DIR / "metrics.json").write_text(json.dumps(metrics, indent=2))
        print(json.dumps(metrics, indent=2))
        return metrics
    finally:
        spark.stop()
