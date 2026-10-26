"""
Week 3 - BR1 (Member B)
Demand Heatmap Analysis.

Schema target (docs/database_schema.md):
  DEMAND_HEATMAP(
    heatmap_id BIGINT,
    zone_id INT,
    period_date DATE (partition),
    hour_slot INT,
    trip_count INT,
    demand_density FLOAT,
    borough STRING
  )

Sources:
  - Cleaned trips: taxi_db.trips_cleaned (created by apps/batch/00_data_cleaning.py)
  - Zone reference: taxi_db.taxi_zone (created by apps/ingest/02_ingest.py)

Run:
    docker exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark/apps/batch/br1_demand_heatmap.py
"""

# pylint: disable=import-error

import sys
from pathlib import Path

# spark-submit only adds the script dir to sys.path — `pipeline` lives under apps/
_APPS_ROOT = Path(__file__).resolve().parent.parent
if str(_APPS_ROOT) not in sys.path:
    sys.path.insert(0, str(_APPS_ROOT))

from pyspark.sql import DataFrame
from pyspark.sql import Window
from pyspark.sql import functions as F

from pipeline.pipeline_utils import get_spark, log_step, write_parquet

# ── Constants ─────────────────────────────────────────────────────────────────
DB_NAME = "taxi_db"

INPUT_TRIPS_TABLE = f"{DB_NAME}.trips_cleaned"
INPUT_HOURLY_DEMAND_VIEW = f"{DB_NAME}.v_hourly_zone_demand"
INPUT_ZONE_TABLE = f"{DB_NAME}.taxi_zone"

FALLBACK_TRIPS_PATH = "hdfs://namenode:9000/taxi/cleaned"
FALLBACK_ZONE_PATH = "hdfs://namenode:9000/taxi/core/taxi_zone"

OUTPUT_PATH = "hdfs://namenode:9000/taxi/batch/demand_heatmap"
OUTPUT_TABLE = f"{DB_NAME}.demand_heatmap"


def _has_cols(df: DataFrame, cols: list[str]) -> bool:
    s = set(df.columns)
    return all(c in s for c in cols)


def _read_trips(spark) -> DataFrame:
    try:
        # Prefer curated warehouse view: already joined with taxi_zone and carries borough.
        # This keeps data-quality rules in the transform layer, not in BR1 mart logic.
        log_step(f"Reading hourly demand view from Hive: {INPUT_HOURLY_DEMAND_VIEW}")
        return spark.table(INPUT_HOURLY_DEMAND_VIEW)
    except Exception as e:
        log_step(f"WARNING: View read failed ({e}); falling back to {INPUT_TRIPS_TABLE}")
    try:
        log_step(f"Reading cleaned trips from Hive: {INPUT_TRIPS_TABLE}")
        return spark.table(INPUT_TRIPS_TABLE)
    except Exception as e:
        log_step(f"WARNING: Hive table read failed ({e}); falling back to {FALLBACK_TRIPS_PATH}")
        return spark.read.parquet(FALLBACK_TRIPS_PATH)


def _read_zones(spark) -> DataFrame:
    try:
        log_step(f"Reading zones from Hive: {INPUT_ZONE_TABLE}")
        return spark.table(INPUT_ZONE_TABLE)
    except Exception as e:
        log_step(f"WARNING: Hive table read failed ({e}); falling back to {FALLBACK_ZONE_PATH}")
        return spark.read.parquet(FALLBACK_ZONE_PATH)


def normalize_trip_columns(df: DataFrame) -> DataFrame:
    """
    Normalize trip columns for BR1.

    Supports both:
      - cleaned staging schema (pickup_zone, pickup_datetime as unix micros BIGINT)
      - core trip schema (pickup_zone_id, pickup_datetime as TIMESTAMP)
    """
    # Path A: already-aggregated hourly view (zone_id, borough, pickup_date, pickup_hour, trip_count)
    if _has_cols(df, ["zone_id", "borough", "pickup_date", "pickup_hour", "trip_count"]):
        return (
            df.select(
                F.col("zone_id").cast("int").alias("zone_id"),
                F.col("borough").cast("string").alias("borough"),
                F.col("pickup_date").cast("string").alias("period_date"),
                F.col("pickup_hour").cast("int").alias("hour_slot"),
                F.col("trip_count").cast("int").alias("trip_count"),
            )
            .filter(F.col("zone_id").isNotNull() & (F.col("zone_id") > F.lit(0)))
            .filter(F.col("borough").isNotNull())
            .filter(F.col("hour_slot").between(0, 23))
        )

    # Path B: raw/cleaned trips (need timestamp → date/hour aggregation)
    if "pickup_datetime" not in df.columns:
        raise ValueError("Missing pickup_datetime.")

    zone_col = None
    for candidate in ("pickup_zone_id", "pickup_zone"):
        if candidate in df.columns:
            zone_col = candidate
            break
    if zone_col is None:
        raise ValueError("Missing pickup zone column (pickup_zone_id or pickup_zone).")

    # If pickup_datetime is stored as unix microseconds (BIGINT), convert to TIMESTAMP.
    # If it's already TIMESTAMP, cast keeps it stable.
    pickup_ts = F.when(
        F.col("pickup_datetime").cast("string").rlike("^[0-9]+$"),
        F.timestamp_micros(F.col("pickup_datetime").cast("long")),
    ).otherwise(F.col("pickup_datetime").cast("timestamp"))

    return (
        df.withColumn("pickup_ts", pickup_ts)
        .withColumn("zone_id", F.col(zone_col).cast("int"))
        .filter(F.col("pickup_ts").isNotNull() & F.col("zone_id").isNotNull())
    )


def aggregate_demand(df_trips: DataFrame) -> DataFrame:
    """Spark logic: GROUP BY zone_id, DATE(pickup_ts), HOUR(pickup_ts)."""
    # If we already have the hourly view schema, keep it (no re-aggregation).
    if _has_cols(df_trips, ["zone_id", "borough", "period_date", "hour_slot", "trip_count"]):
        return df_trips
    return (
        df_trips.groupBy(
            F.col("zone_id"),
            F.to_date("pickup_ts").alias("period_date"),
            F.hour("pickup_ts").cast("int").alias("hour_slot"),
        )
        .agg(F.count(F.lit(1)).cast("int").alias("trip_count"))
        .filter(F.col("hour_slot").between(0, 23))
    )


def add_demand_density(df: DataFrame) -> DataFrame:
    """
    Density skeleton.

    Current choice: normalize by the day's max (range [0, 1]) so it works
    without zone area input.

    Replace later with: trips / zone_area (needs zone area dataset).
    """
    w = Window.partitionBy("period_date")
    denom = F.greatest(F.max("trip_count").over(w), F.lit(1))
    return df.withColumn("demand_density", (F.col("trip_count") / denom).cast("float"))


def enrich_borough(df_heatmap: DataFrame, df_zone: DataFrame) -> DataFrame:
    # If borough already exists (from v_hourly_zone_demand), just finalize schema.
    if "borough" in df_heatmap.columns:
        return df_heatmap.select(
            F.xxhash64("zone_id", "period_date", "hour_slot").cast("bigint").alias("heatmap_id"),
            F.col("zone_id").cast("int").alias("zone_id"),
            F.col("period_date"),
            F.col("hour_slot").cast("int").alias("hour_slot"),
            F.col("trip_count").cast("int").alias("trip_count"),
            F.col("demand_density").cast("float").alias("demand_density"),
            F.col("borough").cast("string").alias("borough"),
        )

    if "zone_id" not in df_zone.columns or "borough" not in df_zone.columns:
        raise ValueError("Zone reference must have columns: zone_id, borough.")

    z = (
        df_zone.select(
            F.col("zone_id").cast("int").alias("zone_id"),
            F.col("borough").cast("string").alias("borough"),
        )
        .dropDuplicates(["zone_id"])
    )

    joined = df_heatmap.join(z, on="zone_id", how="left")

    return joined.select(
        F.xxhash64("zone_id", "period_date", "hour_slot").cast("bigint").alias("heatmap_id"),
        F.col("zone_id").cast("int").alias("zone_id"),
        F.col("period_date"),
        F.col("hour_slot").cast("int").alias("hour_slot"),
        F.col("trip_count").cast("int").alias("trip_count"),
        F.col("demand_density").cast("float").alias("demand_density"),
        F.col("borough").cast("string").alias("borough"),
    )


def refresh_hive_table(spark) -> None:
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB_NAME}")
    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS {OUTPUT_TABLE} (
            heatmap_id BIGINT,
            zone_id INT,
            hour_slot INT,
            trip_count INT,
            demand_density FLOAT,
            borough STRING
        )
        PARTITIONED BY (period_date DATE)
        STORED AS PARQUET
        LOCATION '{OUTPUT_PATH}'
        """
    )
    spark.sql(f"MSCK REPAIR TABLE {OUTPUT_TABLE}")


def main() -> None:
    spark = get_spark("W3_B_BR1_DemandHeatmap")

    df_trips_raw = _read_trips(spark)
    df_zone = _read_zones(spark)

    log_step("Normalizing trip columns")
    df_trips = normalize_trip_columns(df_trips_raw)

    log_step("Aggregating demand (zone, date, hour)")
    df_agg = aggregate_demand(df_trips)

    log_step("Computing demand density")
    df_den = add_demand_density(df_agg)

    log_step("Enriching borough")
    df_out = enrich_borough(df_den, df_zone)

    log_step(f"Writing Parquet output: {OUTPUT_PATH}")
    write_parquet(df_out, OUTPUT_PATH, partition_by=["period_date"])

    log_step("Refreshing Hive external table")
    refresh_hive_table(spark)

    log_step("Preview top rows")
    df_out.orderBy(F.col("period_date").desc(), F.col("trip_count").desc()).show(20, truncate=False)

    print("[br1_demand_heatmap] Done.")
    spark.stop()


if __name__ == "__main__":
    main()

