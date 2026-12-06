"""
Smoke check for BR6 fleet utilization streaming output (`bus_db.fleet_status`).

Run:
    docker exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark/apps/quality/br6_smoke_check.py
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
BR6_TABLE = f"{DB}.fleet_status"


def _assert(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def _require_cols(df: DataFrame, cols: list[str], label: str) -> None:
    missing = [c for c in cols if c not in df.columns]
    _assert(not missing, f"[{label}] Missing columns: {missing}")


def check_br6(spark) -> None:
    metrics = PipelineMetrics(table_name="br6_fleet_status_smoke")

    log_step(f"[BR6] Reading Hive table: {BR6_TABLE}")
    df = spark.table(BR6_TABLE)
    metrics.record_count("rows_total", df)

    required = [
        "fleet_id",
        "route_id",
        "route_no",
        "window_start",
        "window_end",
        "active_count",
        "idle_count",
        "total_buses",
        "active_pct",
        "idle_pct",
    ]
    _require_cols(df, required, "BR6")

    if df.limit(1).count() == 0:
        log_step("[BR6] No rows (stream may not have run yet). Schema OK.")
        return

    bad_window = df.filter(F.col("window_end") <= F.col("window_start")).count()
    metrics.record("bad_window_rows", bad_window)

    bad_total = df.filter(
        F.col("total_buses") != (F.col("active_count") + F.col("idle_count"))
    ).count()
    metrics.record("bad_total_buses_rows", bad_total)

    neg = df.filter(
        (F.col("active_count") < 0)
        | (F.col("idle_count") < 0)
        | (F.col("total_buses") < 0)
    ).count()
    metrics.record("negative_count_rows", neg)

    bad_pct = df.filter(F.col("total_buses") > 0).filter(
        (F.col("active_pct") < 0)
        | (F.col("active_pct") > 1)
        | (F.col("idle_pct") < 0)
        | (F.col("idle_pct") > 1)
        | (F.abs(F.col("active_pct") + F.col("idle_pct") - F.lit(1.0)) > F.lit(1e-6))
    )
    bad_pct_n = bad_pct.count()
    metrics.record("bad_pct_rows", bad_pct_n)

    metrics.print_summary()
    _assert(bad_window == 0, "[BR6] Found window_end <= window_start.")
    _assert(bad_total == 0, "[BR6] total_buses != active_count + idle_count.")
    _assert(neg == 0, "[BR6] Negative counts found.")
    _assert(bad_pct_n == 0, "[BR6] active_pct/idle_pct inconsistent with total_buses > 0.")


def main() -> None:
    spark = get_spark("Smoke_Bus_BR6_FleetStatus")
    check_br6(spark)
    print("[br6_smoke_check] PASS")
    spark.stop()


if __name__ == "__main__":
    main()
