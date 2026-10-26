"""
Week 4 - BR3 (Member B)
Route optimization data preparation (batch).

Output matches `ddl/create_tables.hql` — `taxi_db.route_stats`:
  route_id, pickup_zone_id, dropoff_zone_id, time_slot (STRING),
  avg_duration_min, avg_distance_km, trip_count

time_slot buckets by pickup local hour (UTC per Spark session): night 0–4,
morning 5–11, afternoon 12–16, evening 17–23.

Sources:
  - Cleaned trips: taxi_db.trips_cleaned (apps/batch/00_data_cleaning.py)

Run:
    docker exec spark-master /opt/spark/bin/spark-submit \\
        --master spark://spark-master:7077 \\
        /opt/spark/apps/batch/br3_route_optimization_data_preparation.py
"""

# pylint: disable=import-error

import sys
from pathlib import Path

_APPS_ROOT = Path(__file__).resolve().parent.parent
if str(_APPS_ROOT) not in sys.path:
    sys.path.insert(0, str(_APPS_ROOT))

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline.pipeline_utils import get_spark, log_step, write_parquet

# ── Constants ────────────────────────────────────────────────────────────────
DB_NAME = "taxi_db"

INPUT_TRIPS_TABLE = f"{DB_NAME}.trips_cleaned"
FALLBACK_TRIPS_PATH = "hdfs://namenode:9000/taxi/cleaned"

OUTPUT_PATH = "hdfs://namenode:9000/taxi/batch/route_stats"
OUTPUT_TABLE = f"{DB_NAME}.route_stats"

# TLC trip_distance is miles; schema expects km
MILES_TO_KM = 1.60934


# ── Read ─────────────────────────────────────────────────────────────────────
def _read_trips(spark) -> DataFrame:
    try:
        log_step(f"Reading trips from Hive: {INPUT_TRIPS_TABLE}")
        return spark.table(INPUT_TRIPS_TABLE)
    except Exception as e:
        log_step(f"Fallback to parquet: {e}")
        return spark.read.parquet(FALLBACK_TRIPS_PATH)


# ── Normalize ────────────────────────────────────────────────────────────────
def normalize_trip_columns(df: DataFrame) -> DataFrame:
    pickup_zone = None
    for c in ("pickup_zone_id", "pickup_zone"):
        if c in df.columns:
            pickup_zone = c

    dropoff_zone = None
    for c in ("dropoff_zone_id", "dropoff_zone"):
        if c in df.columns:
            dropoff_zone = c

    if not pickup_zone or not dropoff_zone:
        raise ValueError("Missing pickup/dropoff zone columns")

    pickup_ts = F.when(
        F.col("pickup_datetime").cast("string").rlike("^[0-9]+$"),
        F.timestamp_micros(F.col("pickup_datetime").cast("long")),
    ).otherwise(F.col("pickup_datetime").cast("timestamp"))

    dropoff_ts = F.when(
        F.col("dropoff_datetime").cast("string").rlike("^[0-9]+$"),
        F.timestamp_micros(F.col("dropoff_datetime").cast("long")),
    ).otherwise(F.col("dropoff_datetime").cast("timestamp"))

    return (
        df.withColumn("pickup_ts", pickup_ts)
        .withColumn("dropoff_ts", dropoff_ts)
        .withColumn("pickup_zone_id", F.col(pickup_zone).cast("int"))
        .withColumn("dropoff_zone_id", F.col(dropoff_zone).cast("int"))
        .filter(
            F.col("pickup_ts").isNotNull()
            & F.col("dropoff_ts").isNotNull()
            & F.col("pickup_zone_id").isNotNull()
            & F.col("dropoff_zone_id").isNotNull()
        )
    )


def pickup_time_slot_expr():
    """Map hour(pickup_ts) to morning | afternoon | evening | night."""
    h = F.hour("pickup_ts")
    return (
        F.when((h >= F.lit(5)) & (h <= F.lit(11)), F.lit("morning"))
        .when((h >= F.lit(12)) & (h <= F.lit(16)), F.lit("afternoon"))
        .when((h >= F.lit(17)) & (h <= F.lit(23)), F.lit("evening"))
        .otherwise(F.lit("night"))
    )


# ── Feature Engineering ──────────────────────────────────────────────────────
def add_trip_features(df: DataFrame) -> DataFrame:
    df = df.withColumn(
        "duration_min",
        (F.unix_timestamp("dropoff_ts") - F.unix_timestamp("pickup_ts")) / 60.0,
    )

    distance_col = None
    for c in ("trip_distance", "distance"):
        if c in df.columns:
            distance_col = c

    miles = F.col(distance_col).cast("double") if distance_col else F.lit(None).cast("double")
    df = df.withColumn("distance_km", miles * F.lit(MILES_TO_KM))
    df = df.withColumn("time_slot", pickup_time_slot_expr())
    return df


# ── Aggregation ──────────────────────────────────────────────────────────────
def aggregate_routes(df: DataFrame) -> DataFrame:
    return (
        df.groupBy("pickup_zone_id", "dropoff_zone_id", "time_slot")
        .agg(
            F.count("*").cast("int").alias("trip_count"),
            F.avg("duration_min").cast("double").alias("avg_duration_min"),
            F.avg("distance_km").cast("double").alias("avg_distance_km"),
        )
    )


# ── Final Schema ─────────────────────────────────────────────────────────────
def finalize_schema(df: DataFrame) -> DataFrame:
    return df.select(
        F.xxhash64("pickup_zone_id", "dropoff_zone_id", "time_slot").cast("long").alias("route_id"),
        "pickup_zone_id",
        "dropoff_zone_id",
        "time_slot",
        "avg_duration_min",
        "avg_distance_km",
        "trip_count",
    )


# ── Hive ─────────────────────────────────────────────────────────────────────
def refresh_hive_table(spark) -> None:
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB_NAME}")

    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS {OUTPUT_TABLE} (
            route_id BIGINT,
            pickup_zone_id INT,
            dropoff_zone_id INT,
            time_slot STRING,
            avg_duration_min DOUBLE,
            avg_distance_km DOUBLE,
            trip_count INT
        )
        STORED AS PARQUET
        LOCATION '{OUTPUT_PATH}'
        TBLPROPERTIES ("parquet.compression"="SNAPPY")
        """
    )


# ── Main ─────────────────────────────────────────────────────────────────────
def main() -> None:
    spark = get_spark("W4_B_BR3_RouteStats")

    df_raw = _read_trips(spark)

    log_step("Normalizing data")
    df_norm = normalize_trip_columns(df_raw)

    log_step("Adding trip features")
    df_feat = add_trip_features(df_norm)

    log_step("Aggregating routes")
    df_agg = aggregate_routes(df_feat)

    log_step("Finalizing schema")
    df_out = finalize_schema(df_agg)

    log_step("Writing output")
    write_parquet(df_out, OUTPUT_PATH, partition_by=None)

    log_step("Refreshing Hive table")
    refresh_hive_table(spark)
    spark.sql(f"REFRESH TABLE {OUTPUT_TABLE}")

    df_out.show(20, truncate=False)

    print("[br3_route_optimization_data_preparation] Done.")
    spark.stop()


if __name__ == "__main__":
    main()

