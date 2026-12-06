"""
Smoke checks for BR3 (bus_db.route_stats) and BR4 (bus_db.bus_event).

Run:
    docker exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark/apps/quality/br3_br4_smoke_check.py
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

BR3_TABLE = f"{DB}.route_stats"
BR4_TABLE = f"{DB}.bus_event"

TIME_SLOTS = ("morning", "afternoon", "evening", "night")
ALERT_TYPES = ("out_of_bounds", "speeding", "prolonged_idle", "none")
EVENT_TYPES = ("waypoint", "speed_alert", "idle_alert", "geo_alert")


def _assert(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def _require_cols(df: DataFrame, cols: list[str], label: str) -> None:
    missing = [c for c in cols if c not in df.columns]
    _assert(not missing, f"[{label}] Missing columns: {missing}")


def check_br3(spark) -> None:
    metrics = PipelineMetrics(table_name="br3_route_stats_smoke")

    log_step(f"[BR3] Reading Hive table: {BR3_TABLE}")
    df = spark.table(BR3_TABLE)
    metrics.record_count("rows_total", df)

    required = [
        "stats_id",
        "route_id",
        "route_no",
        "time_slot",
        "avg_speed_kmh",
        "max_speed_kmh",
        "active_buses",
        "total_pings",
        "door_events",
        "period_date",
    ]
    _require_cols(df, required, "BR3")

    if df.limit(1).count() == 0:
        log_step("[BR3] No rows (run BR3 batch job). Schema OK.")
        return

    bad_slot = df.filter(~F.col("time_slot").isin(list(TIME_SLOTS))).count()
    metrics.record("bad_time_slot_rows", bad_slot)

    bad_pings = df.filter(F.col("total_pings") <= 0).count()
    metrics.record("bad_ping_count_rows", bad_pings)

    bad_null = df.filter(F.col("route_id").isNull() | F.col("route_no").isNull()).count()
    metrics.record("bad_null_route_rows", bad_null)

    metrics.print_summary()
    _assert(bad_slot == 0, "[BR3] time_slot not in {morning, afternoon, evening, night}.")
    _assert(bad_pings == 0, "[BR3] Found total_pings <= 0.")
    _assert(bad_null == 0, "[BR3] Null route ids found.")


def check_br4(spark) -> None:
    metrics = PipelineMetrics(table_name="br4_bus_event_smoke")

    log_step(f"[BR4] Reading Hive table: {BR4_TABLE}")
    df = spark.table(BR4_TABLE)
    metrics.record_count("rows_total", df)

    required = [
        "event_id",
        "vehicle",
        "route_id",
        "route_no",
        "event_type",
        "event_timestamp",
        "speed_kmh",
        "longitude",
        "latitude",
        "anomaly_flag",
        "alert_type",
        "severity",
        "stream_watermark",
    ]
    _require_cols(df, required, "BR4")

    if df.limit(1).count() == 0:
        log_step("[BR4] No rows found (stream may not have run yet). Schema OK.")
        return

    bad_alert = df.filter(~F.col("alert_type").isin(list(ALERT_TYPES))).count()
    metrics.record("bad_alert_type_rows", bad_alert)

    bad_type = df.filter(~F.col("event_type").isin(list(EVENT_TYPES))).count()
    metrics.record("bad_event_type_rows", bad_type)

    bad_ts = df.filter(F.col("event_timestamp").isNull()).count()
    metrics.record("bad_event_ts_rows", bad_ts)

    metrics.print_summary()
    _assert(bad_alert == 0, "[BR4] alert_type not in expected set.")
    _assert(bad_type == 0, "[BR4] event_type not in expected set.")
    _assert(bad_ts == 0, "[BR4] Null event_timestamp.")


def main() -> None:
    spark = get_spark("Smoke_Bus_BR3_BR4")
    check_br3(spark)
    check_br4(spark)
    print("[br3_br4_smoke_check] PASS")
    spark.stop()


if __name__ == "__main__":
    main()
