"""
Week 2 - Task 5 (Member C)
Data validation and quality check script for the cleaned Yellow Taxi dataset.

Checks performed:
  1. Schema conformance (required columns present, correct types)
  2. Null rates per column (fail if critical column > threshold)
  3. Value range checks (numeric columns)
  4. Duplicate rate
  5. Referential integrity with zone_reference
  6. Temporal validity (dates within expected window)
  7. Cardinality / distribution sanity

Results are printed as a structured report and persisted to taxi_db.dq_summary.

Run:
    docker exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark/apps/quality/data_validation.py
"""

import sys
from pathlib import Path
from typing import List, Tuple

_APPS_ROOT = Path(__file__).resolve().parent.parent
if str(_APPS_ROOT) not in sys.path:
    sys.path.insert(0, str(_APPS_ROOT))

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline.pipeline_utils import (
    get_spark, log_step, PipelineMetrics
)

# ── Config ────────────────────────────────────────────────────────────────────
CLEANED_PATH = "hdfs://namenode:9000/taxi/cleaned"

# (column, max_allowed_null_rate)
NULL_THRESHOLDS: List[Tuple[str, float]] = [
    ("pickup_datetime",  0.001),
    ("dropoff_datetime", 0.001),
    ("pickup_zone",      0.001),
    ("dropoff_zone",     0.001),
    ("fare_amount",      0.001),
    ("trip_distance",    0.001),
    ("total_amount",     0.001),
    ("passenger_count",  0.05),
    ("payment_type",     0.05),
]

RANGE_CHECKS: List[Tuple[str, float, float]] = [
    ("trip_distance",     0.0,  300.0),
    ("fare_amount",       0.0,  1000.0),
    ("total_amount",      0.0,  2000.0),
    ("passenger_count",   1,    8),
    ("trip_duration_min", 0.0,  600.0),
    ("tip_amount",        0.0,  600.0),
]

# Data is from NYC TLC 2025 Yellow Taxi
DATE_MIN = "2023-01-01"
DATE_MAX = "2025-12-31"


class ValidationResult:
    def __init__(self):
        self.checks: List[dict] = []

    def add(self, name: str, passed: bool, detail: str = ""):
        status = "PASS" if passed else "FAIL"
        self.checks.append({"name": name, "status": status, "detail": detail})

    def print_report(self):
        print("\n" + "=" * 60)
        print("  DATA QUALITY REPORT")
        print("=" * 60)
        fails = 0
        for c in self.checks:
            icon = "✓" if c["status"] == "PASS" else "✗"
            print(f"  {icon} [{c['status']}] {c['name']}")
            if c["detail"]:
                print(f"         {c['detail']}")
            if c["status"] == "FAIL":
                fails += 1
        print("=" * 60)
        print(f"  Total checks : {len(self.checks)}")
        print(f"  Passed       : {len(self.checks) - fails}")
        print(f"  Failed       : {fails}")
        print("=" * 60)
        return fails

    def exit_code(self) -> int:
        return 1 if any(c["status"] == "FAIL" for c in self.checks) else 0


def check_schema(df: DataFrame, result: ValidationResult):
    required = {
        "trip_id", "vendor_id", "pickup_datetime", "dropoff_datetime",
        "passenger_count", "trip_distance", "pickup_zone", "dropoff_zone",
        "fare_amount", "tip_amount", "total_amount",
        "payment_type", "year", "month",
    }
    actual = set(df.columns)
    missing = required - actual
    result.add(
        "Schema: required columns present",
        len(missing) == 0,
        f"Missing: {missing}" if missing else f"{len(required)} columns OK"
    )


def check_nulls(df: DataFrame, total: int, result: ValidationResult):
    for col_name, max_rate in NULL_THRESHOLDS:
        if col_name not in df.columns:
            result.add(f"Null check: {col_name}", False, "column missing")
            continue
        null_count = df.filter(F.col(col_name).isNull()).count()
        rate = null_count / total if total > 0 else 0
        result.add(
            f"Null rate: {col_name} ≤ {max_rate:.1%}",
            rate <= max_rate,
            f"null count={null_count:,} ({rate:.3%})"
        )


def check_ranges(df: DataFrame, total: int, result: ValidationResult):
    for col_name, lo, hi in RANGE_CHECKS:
        if col_name not in df.columns:
            result.add(f"Range check: {col_name}", False, "column missing")
            continue
        out_of_range = df.filter(
            ~F.col(col_name).between(lo, hi)
        ).count()
        rate = out_of_range / total if total > 0 else 0
        result.add(
            f"Range [{lo}, {hi}]: {col_name}",
            out_of_range == 0,
            f"{out_of_range:,} out-of-range rows ({rate:.3%})"
        )


def check_duplicates(df: DataFrame, total: int, result: ValidationResult):
    dedup_keys = ["pickup_datetime", "dropoff_datetime",
                  "pickup_zone", "dropoff_zone", "vendor_id", "total_amount"]
    dedup_count = df.dropDuplicates(dedup_keys).count()
    dup_count = total - dedup_count
    rate = dup_count / total if total > 0 else 0
    result.add(
        "Duplicate rate < 1%",
        rate < 0.01,
        f"{dup_count:,} duplicates ({rate:.3%})"
    )


def check_referential_integrity(df: DataFrame, spark: SparkSession,
                                 result: ValidationResult):
    try:
        zones = spark.read.parquet("hdfs://namenode:9000/taxi/core/taxi_zone/")
        valid_ids = zones.select("zone_id").distinct()
        invalid_pickup = df.join(
            valid_ids, df.pickup_zone == valid_ids.zone_id, how="left_anti"
        ).count()
        invalid_dropoff = df.join(
            valid_ids, df.dropoff_zone == valid_ids.zone_id, how="left_anti"
        ).count()
        result.add(
            "Ref integrity: pickup_zone in zone_reference",
            invalid_pickup == 0,
            f"{invalid_pickup:,} unknown pickup zones"
        )
        result.add(
            "Ref integrity: dropoff_zone in zone_reference",
            invalid_dropoff == 0,
            f"{invalid_dropoff:,} unknown dropoff zones"
        )
    except Exception as e:
        result.add("Ref integrity: zone_reference", False, f"Could not load zones: {e}")


def check_dates(df: DataFrame, result: ValidationResult):
    # Cleaned Parquet stores pickup as BIGINT microseconds (Hive); compare by calendar date.
    pickup_date = F.to_date(F.timestamp_micros(F.col("pickup_datetime")))
    out_of_window = df.filter(
        (pickup_date < F.lit(DATE_MIN)) | (pickup_date > F.lit(DATE_MAX))
    ).count()
    result.add(
        f"Pickup date in [{DATE_MIN}, {DATE_MAX}]",
        out_of_window == 0,
        f"{out_of_window:,} rows outside window"
    )
    bad_order = df.filter(
        F.col("dropoff_datetime") <= F.col("pickup_datetime")
    ).count()
    result.add(
        "dropoff_datetime > pickup_datetime",
        bad_order == 0,
        f"{bad_order:,} rows with reversed timestamps"
    )


def check_distribution(df: DataFrame, metrics: PipelineMetrics, result: ValidationResult):
    stats = df.select(
        F.count("*").alias("total"),
        F.mean("fare_amount").alias("avg_fare"),
        F.mean("trip_distance").alias("avg_dist"),
        F.mean("passenger_count").alias("avg_pax"),
        F.countDistinct("pickup_zone").alias("distinct_pickup_zones"),
    ).first()

    metrics.record("total_records",         stats["total"])
    metrics.record("avg_fare_amount",        stats["avg_fare"])
    metrics.record("avg_trip_distance_mi",   stats["avg_dist"])
    metrics.record("avg_passenger_count",    stats["avg_pax"])
    metrics.record("distinct_pickup_zones",  stats["distinct_pickup_zones"])

    result.add("avg_fare > $5", stats["avg_fare"] > 5.0,
               f"avg_fare={stats['avg_fare']:.2f}")
    result.add("avg_trip_distance > 0.5 mi", stats["avg_dist"] > 0.5,
               f"avg_dist={stats['avg_dist']:.3f}")
    result.add("distinct_pickup_zones >= 50", stats["distinct_pickup_zones"] >= 50,
               f"zones={stats['distinct_pickup_zones']}")


def main():
    spark = get_spark("W2_C_DataValidation")
    result = ValidationResult()
    metrics = PipelineMetrics(table_name="trips_cleaned")

    log_step("Loading cleaned dataset...")
    df = spark.read.parquet(CLEANED_PATH)
    df.cache()
    total = df.count()
    metrics.record("input_rows", total)
    print(f"  Loaded {total:,} rows.")

    log_step("Running validation checks...")
    check_schema(df, result)
    check_nulls(df, total, result)
    check_ranges(df, total, result)
    check_duplicates(df, total, result)
    check_referential_integrity(df, spark, result)
    check_dates(df, result)
    check_distribution(df, metrics, result)

    fails = result.print_report()
    metrics.print_summary()
    metrics.persist(spark)

    df.unpersist()
    spark.stop()
    sys.exit(0 if fails == 0 else 1)


if __name__ == "__main__":
    main()
