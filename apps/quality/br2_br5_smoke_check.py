"""
Smoke checks for BR2 (bus_db.route_operations) and BR5 (bus_db.route_headway).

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

DB = "bus_db"

BR2_TABLE = f"{DB}.route_operations"
BR5_TABLE = f"{DB}.route_headway"


def _assert(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def _require_cols(df: DataFrame, cols: list[str], label: str) -> None:
    missing = [c for c in cols if c not in df.columns]
    _assert(not missing, f"[{label}] Missing columns: {missing}")


def check_br2(spark) -> None:
    metrics = PipelineMetrics(table_name="br2_route_operations_smoke")

    log_step(f"[BR2] Reading Hive table: {BR2_TABLE}")
    df = spark.table(BR2_TABLE)
    metrics.record_count("rows_total", df)

    required = [
        "ops_id",
        "route_id",
        "route_no",
        "total_pings",
        "active_buses",
        "active_drivers",
        "avg_speed_kmh",
        "ignition_on_pct",
        "aircon_on_pct",
        "door_events",
        "total_distance_km",
        "period_date",
    ]
    _require_cols(df, required, "BR2")

    if df.limit(1).count() == 0:
        log_step("[BR2] No rows (run BR2 batch job). Schema OK.")
        return

    bad_nulls = df.filter(
        F.col("route_id").isNull()
        | F.col("route_no").isNull()
        | F.col("period_date").isNull()
        | F.col("total_pings").isNull()
    ).count()
    metrics.record("bad_null_rows", bad_nulls)

    dup_keys = (
        df.groupBy("route_id", "route_no", "period_date")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )
    metrics.record("duplicate_key_groups", dup_keys)

    bad_pings = df.filter(F.col("total_pings") <= 0).count()
    metrics.record("bad_total_pings_rows", bad_pings)

    metrics.print_summary()
    _assert(bad_nulls == 0, "[BR2] Nulls found in critical columns.")
    _assert(dup_keys == 0, "[BR2] Duplicate (route_id, route_no, period_date) groups found.")
    _assert(bad_pings == 0, "[BR2] Found total_pings <= 0.")


def check_br5(spark) -> None:
    metrics = PipelineMetrics(table_name="br5_route_headway_smoke")

    log_step(f"[BR5] Reading Hive table: {BR5_TABLE}")
    df = spark.table(BR5_TABLE)
    metrics.record_count("rows_total", df)

    required = [
        "headway_id",
        "route_id",
        "route_no",
        "window_start",
        "window_end",
        "active_buses",
        "avg_speed_kmh",
        "avg_headway_min",
        "bunching_flag",
    ]
    _require_cols(df, required, "BR5")

    if df.limit(1).count() == 0:
        log_step("[BR5] No rows found (stream may not have run yet). Schema OK.")
        return

    bad_window = df.filter(F.col("window_end") <= F.col("window_start")).count()
    metrics.record("bad_window_rows", bad_window)

    bad_counts = df.filter(F.col("active_buses") < 0).count()
    metrics.record("bad_count_rows", bad_counts)

    bad_flag = df.filter(~F.col("bunching_flag").isin([0, 1])).count()
    metrics.record("bad_flag_rows", bad_flag)

    metrics.print_summary()
    _assert(bad_window == 0, "[BR5] Found window_end <= window_start.")
    _assert(bad_counts == 0, "[BR5] Found negative active_buses.")
    _assert(bad_flag == 0, "[BR5] bunching_flag must be 0 or 1.")


def main() -> None:
    spark = get_spark("Smoke_Bus_BR2_BR5")
    check_br2(spark)
    check_br5(spark)
    print("[br2_br5_smoke_check] PASS")
    spark.stop()


if __name__ == "__main__":
    main()
