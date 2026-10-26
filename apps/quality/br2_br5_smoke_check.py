"""
Smoke checks for BR2 (batch) and BR5 (streaming) outputs.

Run:
    docker exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark/apps/quality/br2_br5_smoke_check.py
"""

from __future__ import annotations

import sys
from pathlib import Path

_APPS_ROOT = Path(__file__).resolve().parent.parent
if str(_APPS_ROOT) not in sys.path:
    sys.path.insert(0, str(_APPS_ROOT))

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline.pipeline_utils import PipelineMetrics, get_spark, log_step

DB = "taxi_db"

BR2_TABLE = f"{DB}.zone_revenue"
BR2_PATH = "hdfs://namenode:9000/taxi/batch/zone_revenue"

BR5_TABLE = f"{DB}.surge_zone"
BR5_PATH = "hdfs://namenode:9000/taxi/stream/surge_zone"


def _assert(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def _require_cols(df: DataFrame, cols: list[str], label: str) -> None:
    missing = [c for c in cols if c not in df.columns]
    _assert(not missing, f"[{label}] Missing columns: {missing}")


def check_br2(spark) -> None:
    metrics = PipelineMetrics(table_name="br2_zone_revenue_smoke")

    log_step(f"[BR2] Reading Hive table: {BR2_TABLE}")
    df = spark.table(BR2_TABLE)
    metrics.record_count("rows_total", df)

    required = [
        "revenue_id",
        "zone_id",
        "total_revenue",
        "total_trips",
        "avg_fare",
        "avg_tip_rate",
        "avg_distance_km",
        "revenue_per_km",
        "period_date",
    ]
    _require_cols(df, required, "BR2")

    # Basic sanity checks
    bad_nulls = df.filter(
        F.col("zone_id").isNull()
        | F.col("period_date").isNull()
        | F.col("total_trips").isNull()
        | F.col("total_revenue").isNull()
    ).count()
    metrics.record("bad_null_rows", bad_nulls)

    dup_keys = (
        df.groupBy("zone_id", "period_date")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )
    metrics.record("duplicate_key_groups", dup_keys)

    bad_trips = df.filter(F.col("total_trips") <= 0).count()
    metrics.record("bad_total_trips_rows", bad_trips)

    metrics.print_summary()
    _assert(bad_nulls == 0, "[BR2] Nulls found in critical columns.")
    _assert(dup_keys == 0, "[BR2] Duplicate (zone_id, period_date) groups found.")
    _assert(bad_trips == 0, "[BR2] Found total_trips <= 0.")


def check_br5(spark) -> None:
    metrics = PipelineMetrics(table_name="br5_surge_zone_smoke")

    log_step(f"[BR5] Reading Hive table: {BR5_TABLE}")
    df = spark.table(BR5_TABLE)
    metrics.record_count("rows_total", df)

    required = [
        "surge_id",
        "zone_id",
        "window_start",
        "window_end",
        "demand_count",
        "supply_count",
        "demand_supply_ratio",
        "surge_multiplier",
        "trigger_flag",
    ]
    _require_cols(df, required, "BR5")

    # If BR5 hasn't run yet, allow empty dataset but still validate schema.
    if df.limit(1).count() == 0:
        log_step("[BR5] No rows found (stream may not have run yet). Schema OK.")
        return

    bad_window = df.filter(F.col("window_end") <= F.col("window_start")).count()
    metrics.record("bad_window_rows", bad_window)

    bad_counts = df.filter((F.col("demand_count") < 0) | (F.col("supply_count") < 0)).count()
    metrics.record("bad_count_rows", bad_counts)

    # Ratio consistency (loose tolerance because of doubles)
    expected_ratio = (
        F.col("demand_count")
        / F.when(F.col("supply_count") > 0, F.col("supply_count")).otherwise(F.lit(1))
    )
    ratio_diff = F.abs(F.col("demand_supply_ratio") - expected_ratio)
    bad_ratio = df.filter(ratio_diff > F.lit(1e-6)).count()
    metrics.record("bad_ratio_rows", bad_ratio)

    bad_trigger = df.filter(
        (F.col("trigger_flag") == F.lit(True)) & (F.col("demand_supply_ratio") <= F.lit(1.5))
    ).count()
    metrics.record("bad_trigger_rows", bad_trigger)

    metrics.print_summary()
    _assert(bad_window == 0, "[BR5] Found window_end <= window_start.")
    _assert(bad_counts == 0, "[BR5] Found negative demand/supply counts.")
    _assert(bad_ratio == 0, "[BR5] demand_supply_ratio inconsistent with counts.")
    _assert(bad_trigger == 0, "[BR5] trigger_flag inconsistent with threshold.")


def main() -> None:
    spark = get_spark("Smoke_BR2_BR5")

    check_br2(spark)
    check_br5(spark)

    print("[br2_br5_smoke_check] PASS")
    spark.stop()


if __name__ == "__main__":
    main()

