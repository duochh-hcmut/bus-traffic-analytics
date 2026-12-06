"""
Data cleaning pipeline for HCMC Bus GPS Telemetry:
handle nulls, duplicates, HCMC GPS bounds, and speed outliers on the
staging Parquet dataset from 02b_denormalize.py.

Outputs cleaned Parquet at hdfs://namenode:9000/bus/cleaned/ and registers
partitions in bus_db.bus_waypoint_cleaned.

Run:
    docker exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark/apps/batch/00_data_cleaning.py
"""

from __future__ import annotations

import sys
from pathlib import Path

_APPS_ROOT = Path(__file__).resolve().parent.parent
if str(_APPS_ROOT) not in sys.path:
    sys.path.insert(0, str(_APPS_ROOT))

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from pipeline.pipeline_utils import get_spark, log_step, write_parquet

# ── Constants ─────────────────────────────────────────────────────────────────
INPUT_PATH = "hdfs://namenode:9000/bus/staging"
OUTPUT_PATH = "hdfs://namenode:9000/bus/cleaned"
DB_NAME = "bus_db"
OUTPUT_TABLE = f"{DB_NAME}.bus_waypoint_cleaned"

# Ho Chi Minh City bounding box + physical bus speed bounds
HCMC_LON_MIN, HCMC_LON_MAX = 106.30, 107.10
HCMC_LAT_MIN, HCMC_LAT_MAX = 10.30, 11.20
SPEED_MIN_KMH, SPEED_MAX_KMH = 0.0, 120.0
EARTH_RADIUS_KM = 6371.0

CRITICAL_COLS = [
    "waypoint_id",
    "vehicle",
    "route_id",
    "route_no",
    "ping_timestamp",
    "longitude",
    "latitude",
]


def print_report(label: str, before: int, after: int) -> None:
    dropped = before - after
    pct = dropped / before * 100 if before > 0 else 0.0
    print(f"  [{label}] dropped {dropped:,} rows ({pct:.2f}%)")


def remove_nulls(df: DataFrame) -> DataFrame:
    return df.dropna(subset=CRITICAL_COLS)


def remove_duplicates(df: DataFrame) -> DataFrame:
    return df.dropDuplicates(["vehicle", "ping_timestamp"])


def filter_hcmc_bounds(df: DataFrame) -> DataFrame:
    return df.filter(
        F.col("longitude").between(HCMC_LON_MIN, HCMC_LON_MAX)
        & F.col("latitude").between(HCMC_LAT_MIN, HCMC_LAT_MAX)
    )


def enrich_speed_and_filter_outliers(df: DataFrame) -> DataFrame:
    """
    Raw JSON `speed` is missing in ~50% of records. When raw `speed` is null,
    estimate speed_kmh from Haversine distance / delta-t between consecutive
    pings of the same vehicle; otherwise keep raw `speed`. Drop physically
    impossible speeds outside [0, 120] km/h.
    """
    w = Window.partitionBy("vehicle").orderBy("ping_timestamp")
    prev_lon = F.lag("longitude").over(w)
    prev_lat = F.lag("latitude").over(w)
    prev_ts = F.lag("ping_timestamp").over(w)

    lat1 = F.radians(prev_lat)
    lat2 = F.radians(F.col("latitude"))
    dlat = lat2 - lat1
    dlon = F.radians(F.col("longitude") - prev_lon)

    a = (
        F.pow(F.sin(dlat / 2.0), 2)
        + F.cos(lat1) * F.cos(lat2) * F.pow(F.sin(dlon / 2.0), 2)
    )
    dist_km = F.lit(2.0 * EARTH_RADIUS_KM) * F.asin(F.sqrt(F.least(F.lit(1.0), a)))
    dt_hours = (F.col("ping_timestamp") - prev_ts).cast("double") / F.lit(3_600_000_000.0)

    inferred_speed = (
        F.when((prev_ts.isNotNull()) & (dt_hours > F.lit(0.0)), dist_km / dt_hours)
        .otherwise(F.lit(0.0))
    )

    df_spd = df.withColumn(
        "speed_kmh",
        F.round(F.coalesce(F.col("speed").cast("double"), inferred_speed), 2).cast("double"),
    )

    return df_spd.filter(F.col("speed_kmh").between(SPEED_MIN_KMH, SPEED_MAX_KMH))


def add_cleaning_flags(df: DataFrame) -> DataFrame:
    """0/1 flags as INT — Hive 2 + Spark Parquet BOOLEAN can cause ParquetDecodingException."""
    return df.withColumn(
        "is_valid_hcmc",
        (
            F.col("longitude").between(HCMC_LON_MIN, HCMC_LON_MAX)
            & F.col("latitude").between(HCMC_LAT_MIN, HCMC_LAT_MAX)
        ).cast("int"),
    )


def main() -> None:
    spark = get_spark("W2_B_BusDataCleaning")

    log_step("Loading denormalized Parquet from staging")
    df = spark.read.parquet(INPUT_PATH)
    initial_count = df.count()
    print(f"  Initial record count: {initial_count:,}")

    # ── Step 1: Remove critical nulls ─────────────────────────────────────────
    log_step("Step 1 - Removing rows with nulls in critical columns")
    df_no_null = remove_nulls(df)
    after_null = df_no_null.count()
    print_report("null removal", initial_count, after_null)

    # ── Step 2: Deduplicate vehicle + timestamp ───────────────────────────────
    log_step("Step 2 - Deduplication (vehicle, ping_timestamp)")
    df_dedup = remove_duplicates(df_no_null)
    after_dedup = df_dedup.count()
    print_report("dedup", after_null, after_dedup)

    # ── Step 3: Filter HCMC bounding box ──────────────────────────────────────
    log_step("Step 3 - Filtering Ho Chi Minh City GPS bounds")
    df_geo = filter_hcmc_bounds(df_dedup)
    after_geo = df_geo.count()
    print_report("geo bounds", after_dedup, after_geo)

    # ── Step 4: Speed enrichment & outlier removal ────────────────────────────
    log_step("Step 4 - Enriching speed_kmh & removing speed outliers")
    df_clean = enrich_speed_and_filter_outliers(df_geo)
    after_clean = df_clean.count()
    print_report("speed outliers", after_geo, after_clean)

    # ── Step 5: Flags + partition columns ─────────────────────────────────────
    log_step("Step 5 - Adding flags & partition columns (year, month)")
    ts_col = F.timestamp_micros(F.col("ping_timestamp"))
    df_out = (
        add_cleaning_flags(df_clean)
        .withColumn("year", F.year(ts_col).cast("int"))
        .withColumn("month", F.month(ts_col).cast("int"))
        .select(
            F.col("waypoint_id").cast("bigint"),
            F.col("vehicle").cast("string"),
            F.col("route_id").cast("int"),
            F.col("route_no").cast("string"),
            F.col("driver").cast("string"),
            F.col("ping_timestamp").cast("bigint"),
            F.col("longitude").cast("double"),
            F.col("latitude").cast("double"),
            F.col("speed_kmh").cast("double"),
            F.col("heading").cast("double"),
            F.col("ignition").cast("int"),
            F.col("aircon").cast("int"),
            F.col("working").cast("int"),
            F.col("door_up").cast("int"),
            F.col("door_down").cast("int"),
            F.col("is_valid_hcmc").cast("int"),
            "year",
            "month",
        )
    )

    total_dropped = initial_count - after_clean
    pct_dropped = (total_dropped / initial_count * 100.0) if initial_count > 0 else 0.0
    print("\n  === Cleaning Summary ===")
    print(f"  Input  : {initial_count:,}")
    print(f"  Output : {after_clean:,}")
    print(f"  Dropped: {total_dropped:,} ({pct_dropped:.2f}%)")

    log_step(f"Writing cleaned data to {OUTPUT_PATH}")
    write_parquet(df_out, OUTPUT_PATH, partition_by=["year", "month"])

    log_step("Refreshing Hive partitions")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB_NAME}")
    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS {OUTPUT_TABLE} (
            waypoint_id    BIGINT,
            vehicle        STRING,
            route_id       INT,
            route_no       STRING,
            driver         STRING,
            ping_timestamp BIGINT,
            longitude      DOUBLE,
            latitude       DOUBLE,
            speed_kmh      DOUBLE,
            heading        DOUBLE,
            ignition       INT,
            aircon         INT,
            working        INT,
            door_up        INT,
            door_down      INT,
            is_valid_hcmc  INT
        )
        PARTITIONED BY (year INT, month INT)
        STORED AS PARQUET
        LOCATION '{OUTPUT_PATH}'
        TBLPROPERTIES ("parquet.compression"="SNAPPY")
        """
    )
    spark.sql(f"MSCK REPAIR TABLE {OUTPUT_TABLE}")

    print("[00_data_cleaning] Done.")
    spark.stop()


if __name__ == "__main__":
    main()
