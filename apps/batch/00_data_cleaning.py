"""
Week 2 - Task 3 (Member B)
Data cleaning pipeline: handle nulls, duplicates, and outliers on the
Parquet dataset from 02b_denormalize.py (staging layer).

Outputs a *cleaned* Parquet layer at /taxi/cleaned/ with a
detailed cleaning report printed to stdout.

Run:
    docker exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark/apps/batch/00_data_cleaning.py
"""

import sys
from pathlib import Path

# spark-submit only adds the script dir to sys.path — `pipeline` lives under apps/
_APPS_ROOT = Path(__file__).resolve().parent.parent
if str(_APPS_ROOT) not in sys.path:
    sys.path.insert(0, str(_APPS_ROOT))

from pyspark.sql import functions as F
from pyspark.sql import DataFrame
from pipeline.pipeline_utils import get_spark, log_step, write_parquet

# ── Constants ─────────────────────────────────────────────────────────────────
INPUT_PATH  = "hdfs://namenode:9000/taxi/staging"
OUTPUT_PATH = "hdfs://namenode:9000/taxi/cleaned"

# Thresholds based on NYC Taxi data domain knowledge
BOUNDS = {
    "trip_distance":     (0.1, 200.0),   # miles; > 200 is unphysical in NYC
    "fare_amount":       (2.5, 800.0),   # USD; < $2.50 = below minimum fare
    "total_amount":      (2.5, 1500.0),
    "passenger_count":   (1,   8),
    "trip_duration_min": (1.0, 300.0),   # 1 min ≤ trip ≤ 5 hours
    "tip_amount":        (0.0, 500.0),
}

CRITICAL_COLS = [
    "pickup_datetime", "dropoff_datetime",
    "pickup_zone", "dropoff_zone",
    "trip_distance", "fare_amount", "total_amount",
]


def print_report(label: str, before: int, after: int) -> None:
    dropped = before - after
    pct = dropped / before * 100 if before > 0 else 0
    print(f"  [{label}] dropped {dropped:,} rows ({pct:.2f}%)")


def remove_nulls(df: DataFrame) -> DataFrame:
    return df.dropna(subset=CRITICAL_COLS)


def remove_duplicates(df: DataFrame) -> DataFrame:
    dedup_keys = ["pickup_datetime", "dropoff_datetime", "pickup_zone",
                  "dropoff_zone", "vendor_id", "total_amount"]
    return df.dropDuplicates(dedup_keys)


def remove_outliers(df: DataFrame) -> DataFrame:
    condition = F.lit(True)
    for col_name, (lo, hi) in BOUNDS.items():
        condition = condition & F.col(col_name).between(lo, hi)
    return df.filter(condition)


def fix_datetime_ordering(df: DataFrame) -> DataFrame:
    """Drop rows where dropoff_datetime <= pickup_datetime."""
    return df.filter(F.col("dropoff_datetime") > F.col("pickup_datetime"))


def add_cleaning_flags(df: DataFrame) -> DataFrame:
    """0/1 flags as INT — Hive 2 + Spark Parquet BOOLEAN often causes ParquetDecodingException."""
    return df.withColumn(
        "is_cash",
        (F.col("payment_type") == 3).cast("int"),
    ).withColumn(
        "is_no_tip",
        ((F.col("tip_amount") == 0) & (F.col("payment_type") == 1)).cast("int"),
    )


def main():
    spark = get_spark("W2_B_DataCleaning")

    log_step("Loading denormalized Parquet from staging")
    df = spark.read.parquet(INPUT_PATH)
    initial_count = df.count()
    print(f"  Initial record count: {initial_count:,}")

    # ── Step 1: Remove critical nulls ─────────────────────────────────────────
    log_step("Step 1 – Removing rows with nulls in critical columns")
    df_no_null = remove_nulls(df)
    print_report("null removal", initial_count, df_no_null.count())
    after_null = df_no_null.count()

    # ── Step 2: Remove duplicates ──────────────────────────────────────────────
    log_step("Step 2 – Deduplication")
    df_dedup = remove_duplicates(df_no_null)
    print_report("dedup", after_null, df_dedup.count())
    after_dedup = df_dedup.count()

    # ── Step 3: Fix datetime ordering ─────────────────────────────────────────
    log_step("Step 3 – Fixing invalid datetime ordering")
    df_dt = fix_datetime_ordering(df_dedup)
    print_report("datetime fix", after_dedup, df_dt.count())
    after_dt = df_dt.count()

    # ── Step 4: Remove outliers ────────────────────────────────────────────────
    log_step("Step 4 – Removing outliers")
    df_clean = remove_outliers(df_dt)
    print_report("outlier removal", after_dt, df_clean.count())
    after_clean = df_clean.count()

    # ── Step 5: Add derived flags ──────────────────────────────────────────────
    log_step("Step 5 – Adding analytical flags")
    df_final = add_cleaning_flags(df_clean)

    # ── Summary ────────────────────────────────────────────────────────────────
    total_dropped = initial_count - after_clean
    print("\n  === Cleaning Summary ===")
    print(f"  Input  : {initial_count:,}")
    print(f"  Output : {after_clean:,}")
    print(f"  Dropped: {total_dropped:,} ({total_dropped/initial_count*100:.2f}%)")

    # ── Write output ───────────────────────────────────────────────────────────
    # Ensure partition columns exist for Parquet partitioning.
    # (Some upstream pipelines may not include year/month in the staging schema.)
    log_step("Deriving partition columns (year, month) from pickup_datetime")
    df_with_parts = (
        df_final
        .withColumn("year", F.year(F.col("pickup_datetime")).cast("int"))
        .withColumn("month", F.month(F.col("pickup_datetime")).cast("int"))
    )

    # Hive table stores pickup/dropoff as BIGINT (epoch µs) for Hive 2 compatibility.
    log_step("Converting timestamps to Unix microseconds (Hive BIGINT alignment)")
    df_out = (
        df_with_parts
        .withColumn("pickup_datetime", F.unix_micros(F.col("pickup_datetime")))
        .withColumn("dropoff_datetime", F.unix_micros(F.col("dropoff_datetime")))
    )
    log_step(f"Writing cleaned data to {OUTPUT_PATH}")
    # Spark will write year/month as directory partitions (not inside Parquet files).
    write_parquet(df_out, OUTPUT_PATH, partition_by=["year", "month"])

    log_step("Refreshing Hive partitions")
    spark.sql("CREATE DATABASE IF NOT EXISTS taxi_db")
    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS taxi_db.trips_cleaned (
            trip_id BIGINT,
            vendor_id INT,
            pickup_datetime BIGINT,
            dropoff_datetime BIGINT,
            passenger_count INT,
            trip_distance DOUBLE,
            pickup_zone INT,
            dropoff_zone INT,
            fare_amount DOUBLE,
            tip_amount DOUBLE,
            total_amount DOUBLE,
            payment_type INT,
            trip_duration_min DOUBLE,
            is_cash INT,
            is_no_tip INT
        )
        PARTITIONED BY (year INT, month INT)
        STORED AS PARQUET
        LOCATION '{OUTPUT_PATH}'
        """
    )
    spark.sql("MSCK REPAIR TABLE taxi_db.trips_cleaned")

    print("[00_data_cleaning] Done.")
    spark.stop()


if __name__ == "__main__":
    main()
