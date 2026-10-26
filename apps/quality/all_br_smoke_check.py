"""
All-in-one smoke check runner for BR1..BR6 outputs.

Run:
    docker exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark/apps/quality/all_br_smoke_check.py

Notes:
  - This is a lightweight correctness/sanity suite, not a unit-test framework.
  - For streaming BR4/BR5/BR6, empty outputs are allowed (stream may not have run yet),
    but schema checks will still be validated.
"""

import sys
from pathlib import Path

_APPS_ROOT = Path(__file__).resolve().parent.parent
if str(_APPS_ROOT) not in sys.path:
    sys.path.insert(0, str(_APPS_ROOT))

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline.pipeline_utils import PipelineMetrics, get_spark, log_step
from quality.br2_br5_smoke_check import check_br2, check_br5
from quality.br3_br4_smoke_check import check_br3, check_br4
from quality.br6_smoke_check import check_br6


def _assert(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def _require_cols(df: DataFrame, cols: list[str], label: str) -> None:
    missing = [c for c in cols if c not in df.columns]
    _assert(not missing, f"[{label}] Missing columns: {missing}")


def check_br1(spark) -> None:
    table = "taxi_db.demand_heatmap"
    metrics = PipelineMetrics(table_name="br1_demand_heatmap_smoke")

    log_step(f"[BR1] Reading Hive table: {table}")
    df = spark.table(table)
    metrics.record_count("rows_total", df)

    required = [
        "heatmap_id",
        "zone_id",
        "hour_slot",
        "trip_count",
        "demand_density",
        "borough",
        "period_date",
    ]
    _require_cols(df, required, "BR1")

    if df.limit(1).count() == 0:
        log_step("[BR1] No rows (run BR1 batch job). Schema OK.")
        return

    bad_hour = df.filter((F.col("hour_slot") < 0) | (F.col("hour_slot") > 23)).count()
    metrics.record("bad_hour_slot_rows", bad_hour)

    dup_keys = (
        df.groupBy("zone_id", "period_date", "hour_slot")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )
    metrics.record("duplicate_key_groups", dup_keys)

    bad_trips = df.filter(F.col("trip_count") <= 0).count()
    metrics.record("bad_trip_count_rows", bad_trips)

    metrics.print_summary()
    _assert(bad_hour == 0, "[BR1] Found hour_slot outside [0, 23].")
    _assert(dup_keys == 0, "[BR1] Duplicate (zone_id, period_date, hour_slot) groups found.")
    _assert(bad_trips == 0, "[BR1] Found trip_count <= 0.")


def main() -> None:
    spark = get_spark("Smoke_All_BR1_BR6")

    log_step("Running BR1 smoke")
    check_br1(spark)

    log_step("Running BR2 smoke")
    check_br2(spark)

    log_step("Running BR3 smoke")
    check_br3(spark)

    log_step("Running BR4 smoke")
    check_br4(spark)

    log_step("Running BR5 smoke")
    check_br5(spark)

    log_step("Running BR6 smoke")
    check_br6(spark)

    print("[all_br_smoke_check] PASS")
    spark.stop()


if __name__ == "__main__":
    main()

