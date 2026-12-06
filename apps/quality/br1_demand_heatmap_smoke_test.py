"""
Smoke test for BR1 bus demand heatmap output (`bus_db.demand_heatmap`).

Run:
    docker exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark/apps/quality/br1_demand_heatmap_smoke_test.py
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

OUTPUT_PATH = "hdfs://namenode:9000/bus/batch/demand_heatmap"
OUTPUT_TABLE = "bus_db.demand_heatmap"

REQUIRED_COLS = [
    "heatmap_id",
    "route_id",
    "route_no",
    "hour_slot",
    "ping_count",
    "unique_buses",
    "demand_density",
    "period_date",
]


def require_columns(df: DataFrame, cols: list[str]) -> None:
    missing = [c for c in cols if c not in df.columns]
    if missing:
        raise ValueError(f"Missing required columns: {missing}")


def count_nulls(df: DataFrame, cols: list[str]) -> dict[str, int]:
    row = (
        df.select(
            *[
                F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).cast("int").alias(c)
                for c in cols
            ]
        )
        .collect()[0]
    )
    return {c: int(row[c]) for c in cols}


def main() -> None:
    spark = get_spark("W3_B_BR1_BusDemandHeatmap_SmokeTest")
    metrics = PipelineMetrics(table_name="demand_heatmap_smoke_test")

    log_step(f"Reading BR1 Hive table: {OUTPUT_TABLE}")
    df = spark.table(OUTPUT_TABLE)
    metrics.record_count("rows_total", df)

    require_columns(df, REQUIRED_COLS)

    critical = ["route_id", "route_no", "period_date", "hour_slot", "ping_count", "demand_density"]
    null_counts = count_nulls(df, critical)
    for k, v in null_counts.items():
        metrics.record(f"nulls_{k}", v)

    dup_cnt = (
        df.groupBy("route_id", "route_no", "period_date", "hour_slot")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )
    metrics.record("duplicate_key_groups", dup_cnt)

    bad_hour = df.filter((F.col("hour_slot") < 0) | (F.col("hour_slot") > 23)).count()
    metrics.record("bad_hour_slot_rows", bad_hour)

    bad_pings = df.filter(F.col("ping_count") <= 0).count()
    metrics.record("bad_ping_count_rows", bad_pings)

    bad_density = df.filter(
        F.col("demand_density").isNull()
        | F.isnan("demand_density")
        | (F.col("demand_density") < 0)
        | (F.col("demand_density") > 1)
    ).count()
    metrics.record("bad_demand_density_rows", bad_density)

    metrics.print_summary()

    if (
        sum(null_counts.values()) > 0
        or dup_cnt > 0
        or bad_hour > 0
        or bad_pings > 0
        or bad_density > 0
    ):
        raise RuntimeError("BR1 smoke test failed. See metrics above.")

    print("[br1_demand_heatmap_smoke_test] PASS")
    spark.stop()


if __name__ == "__main__":
    main()
