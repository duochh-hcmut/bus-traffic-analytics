"""
Data validation and quality check script for the cleaned HCMC Bus GPS dataset.

Checks performed:
  1. Schema conformance (required columns present)
  2. Null rates per column
  3. Value range checks (HCMC coordinates & speed_kmh)
  4. Duplicate rate (vehicle, ping_timestamp)
  5. Referential integrity with vehicle_route
  6. Temporal validity (dates within expected window)
  7. Cardinality / distribution sanity

Results are printed as a structured report and persisted to bus_db.dq_summary.

Run:
    docker exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark/apps/quality/data_validation.py
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import List, Tuple

_APPS_ROOT = Path(__file__).resolve().parent.parent
if str(_APPS_ROOT) not in sys.path:
    sys.path.insert(0, str(_APPS_ROOT))

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline.pipeline_utils import PipelineMetrics, get_spark, log_step

# ── Config ────────────────────────────────────────────────────────────────────
CLEANED_PATH = "hdfs://namenode:9000/bus/cleaned"
VEHICLE_ROUTE_PATH = "hdfs://namenode:9000/bus/core/vehicle_route"

NULL_THRESHOLDS: List[Tuple[str, float]] = [
    ("waypoint_id",    0.001),
    ("vehicle",        0.001),
    ("route_id",       0.001),
    ("route_no",       0.001),
    ("ping_timestamp", 0.001),
    ("longitude",      0.001),
    ("latitude",       0.001),
    ("speed_kmh",      0.001),
    ("driver",         0.60),
]

RANGE_CHECKS: List[Tuple[str, float, float]] = [
    ("longitude", 106.30, 107.10),
    ("latitude",   10.30,  11.20),
    ("speed_kmh",   0.00, 120.00),
]

# data/archive spans 2025-03-20 .. 2025-05-10
DATE_MIN = "2025-03-01"
DATE_MAX = "2025-06-01"


class ValidationResult:
    def __init__(self):
        self.checks: List[dict] = []

    def add(self, name: str, passed: bool, detail: str = ""):
        status = "PASS" if passed else "FAIL"
        self.checks.append({"name": name, "status": status, "detail": detail})

    def print_report(self) -> int:
        print("\n" + "=" * 60)
        print("  BUS TELEMETRY DATA QUALITY REPORT")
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


def check_schema(df: DataFrame, result: ValidationResult) -> None:
    required = {
        "waypoint_id", "vehicle", "route_id", "route_no", "driver",
        "ping_timestamp", "longitude", "latitude", "speed_kmh",
        "is_valid_hcmc", "year", "month",
    }
    actual = set(df.columns)
    missing = required - actual
    result.add(
        "Schema: required columns present",
        len(missing) == 0,
        f"Missing: {missing}" if missing else f"{len(required)} columns OK",
    )


def check_nulls(df: DataFrame, total: int, result: ValidationResult) -> None:
    for col_name, max_rate in NULL_THRESHOLDS:
        if col_name not in df.columns:
            result.add(f"Null check: {col_name}", False, "column missing")
            continue
        null_count = df.filter(F.col(col_name).isNull()).count()
        rate = null_count / total if total > 0 else 0.0
        result.add(
            f"Null rate: {col_name} <= {max_rate:.1%}",
            rate <= max_rate,
            f"null count={null_count:,} ({rate:.3%})",
        )


def check_ranges(df: DataFrame, total: int, result: ValidationResult) -> None:
    for col_name, lo, hi in RANGE_CHECKS:
        if col_name not in df.columns:
            result.add(f"Range check: {col_name}", False, "column missing")
            continue
        out_of_range = df.filter(~F.col(col_name).between(lo, hi)).count()
        rate = out_of_range / total if total > 0 else 0.0
        result.add(
            f"Range [{lo}, {hi}]: {col_name}",
            out_of_range == 0,
            f"{out_of_range:,} out-of-range rows ({rate:.3%})",
        )


def check_duplicates(df: DataFrame, total: int, result: ValidationResult) -> None:
    dedup_count = df.dropDuplicates(["vehicle", "ping_timestamp"]).count()
    dup_count = total - dedup_count
    rate = dup_count / total if total > 0 else 0.0
    result.add(
        "Duplicate rate < 1% (vehicle, ping_timestamp)",
        rate < 0.01,
        f"{dup_count:,} duplicates ({rate:.3%})",
    )


def check_referential_integrity(df: DataFrame, spark: SparkSession, result: ValidationResult) -> None:
    try:
        routes = spark.read.parquet(VEHICLE_ROUTE_PATH)
        valid_vehicles = routes.select("vehicle").distinct()
        unmapped = df.join(valid_vehicles, on="vehicle", how="left_anti").count()
        result.add(
            "Ref integrity: vehicle in vehicle_route",
            unmapped == 0,
            f"{unmapped:,} unmapped vehicles",
        )
    except Exception as exc:
        result.add("Ref integrity: vehicle_route", False, f"Could not load vehicle_route: {exc}")


def check_dates(df: DataFrame, result: ValidationResult) -> None:
    ping_date = F.to_date(F.timestamp_micros(F.col("ping_timestamp")))
    out_of_window = df.filter(
        (ping_date < F.lit(DATE_MIN)) | (ping_date > F.lit(DATE_MAX))
    ).count()
    result.add(
        f"Ping date in [{DATE_MIN}, {DATE_MAX}]",
        out_of_window == 0,
        f"{out_of_window:,} rows outside window",
    )


def check_distribution(df: DataFrame, metrics: PipelineMetrics, result: ValidationResult) -> None:
    stats = df.select(
        F.count("*").alias("total"),
        F.mean("speed_kmh").alias("avg_speed"),
        F.countDistinct("vehicle").alias("distinct_vehicles"),
        F.countDistinct("route_no").alias("distinct_routes"),
    ).first()

    avg_spd = float(stats["avg_speed"] or 0.0)
    n_veh = int(stats["distinct_vehicles"] or 0)
    n_routes = int(stats["distinct_routes"] or 0)

    metrics.record("total_records", stats["total"])
    metrics.record("avg_speed_kmh", avg_spd)
    metrics.record("distinct_vehicles", n_veh)
    metrics.record("distinct_routes", n_routes)

    result.add("total_records > 0", int(stats["total"]) > 0, f"rows={stats['total']:,}")
    result.add("avg_speed_kmh in [0, 80]", 0.0 <= avg_spd <= 80.0, f"avg_speed={avg_spd:.2f} km/h")
    result.add("distinct_routes >= 1", n_routes >= 1, f"routes={n_routes}, vehicles={n_veh}")


def main() -> None:
    spark = get_spark("W2_C_BusDataValidation")
    result = ValidationResult()
    metrics = PipelineMetrics(table_name="bus_waypoint_cleaned")

    log_step("Loading cleaned bus dataset...")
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
    metrics.persist(spark, db="bus_db")

    df.unpersist()
    spark.stop()
    sys.exit(0 if fails == 0 else 1)


if __name__ == "__main__":
    main()
