"""
BR3 (Batch) — Route Velocity & Performance Metrics Preparation.

Output matches `ddl/create_tables.hql` -> `bus_db.route_stats`:
  stats_id, route_id, route_no, time_slot, avg_speed_kmh, max_speed_kmh,
  active_buses, total_pings, door_events, period_date (partition STRING)

time_slot buckets by ping hour (UTC per Spark session): night 0-4,
morning 5-11, afternoon 12-16, evening 17-23.

Sources:
  - Cleaned waypoints: bus_db.bus_waypoint_cleaned (apps/batch/00_data_cleaning.py)

Run:
    docker exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark/apps/batch/br3_route_optimization_data_preparation.py
"""

from __future__ import annotations

import sys
from pathlib import Path

_APPS_ROOT = Path(__file__).resolve().parent.parent
if str(_APPS_ROOT) not in sys.path:
    sys.path.insert(0, str(_APPS_ROOT))

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline.pipeline_utils import get_spark, log_step, write_parquet

# ── Constants ─────────────────────────────────────────────────────────────────
DB_NAME = "bus_db"

INPUT_TABLE = f"{DB_NAME}.bus_waypoint_cleaned"
FALLBACK_PATH = "hdfs://namenode:9000/bus/cleaned"

OUTPUT_PATH = "hdfs://namenode:9000/bus/batch/route_stats"
OUTPUT_TABLE = f"{DB_NAME}.route_stats"


def _read_waypoints(spark) -> DataFrame:
    try:
        log_step(f"Reading cleaned waypoints from Hive: {INPUT_TABLE}")
        return spark.table(INPUT_TABLE)
    except Exception as exc:
        log_step(f"Fallback to parquet: {exc}")
        return spark.read.parquet(FALLBACK_PATH)


def time_slot_expr():
    """Map hour(ping_ts) to morning | afternoon | evening | night."""
    h = F.hour("ping_ts")
    return (
        F.when((h >= F.lit(5)) & (h <= F.lit(11)), F.lit("morning"))
        .when((h >= F.lit(12)) & (h <= F.lit(16)), F.lit("afternoon"))
        .when((h >= F.lit(17)) & (h <= F.lit(23)), F.lit("evening"))
        .otherwise(F.lit("night"))
    )


def normalize_waypoints(df: DataFrame) -> DataFrame:
    ping_ts = F.when(
        F.col("ping_timestamp").cast("string").rlike("^[0-9]+$"),
        F.timestamp_micros(F.col("ping_timestamp").cast("long")),
    ).otherwise(F.col("ping_timestamp").cast("timestamp"))

    return (
        df.withColumn("ping_ts", ping_ts)
        .withColumn("route_id", F.col("route_id").cast("int"))
        .withColumn("route_no", F.col("route_no").cast("string"))
        .withColumn("speed_kmh", F.col("speed_kmh").cast("double"))
        .filter(
            F.col("ping_ts").isNotNull()
            & F.col("route_id").isNotNull()
            & F.col("route_no").isNotNull()
        )
        .withColumn("period_date", F.date_format("ping_ts", "yyyy-MM-dd"))
        .withColumn("time_slot", time_slot_expr())
    )


def aggregate_routes(df: DataFrame) -> DataFrame:
    agg = df.groupBy("route_id", "route_no", "period_date", "time_slot").agg(
        F.round(F.avg("speed_kmh"), 2).cast("double").alias("avg_speed_kmh"),
        F.round(F.max("speed_kmh"), 2).cast("double").alias("max_speed_kmh"),
        F.countDistinct("vehicle").cast("int").alias("active_buses"),
        F.count(F.lit(1)).cast("int").alias("total_pings"),
        F.sum(
            F.when(
                (F.coalesce(F.col("door_up"), F.lit(0)) == 1)
                | (F.coalesce(F.col("door_down"), F.lit(0)) == 1),
                1,
            ).otherwise(0)
        )
        .cast("int")
        .alias("door_events"),
    )

    return agg.select(
        F.xxhash64("route_id", "route_no", "period_date", "time_slot")
        .cast("bigint")
        .alias("stats_id"),
        "route_id",
        "route_no",
        "time_slot",
        "avg_speed_kmh",
        "max_speed_kmh",
        "active_buses",
        "total_pings",
        "door_events",
        "period_date",
    )


def refresh_hive_table(spark) -> None:
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB_NAME}")
    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS {OUTPUT_TABLE} (
            stats_id      BIGINT,
            route_id      INT,
            route_no      STRING,
            time_slot     STRING,
            avg_speed_kmh DOUBLE,
            max_speed_kmh DOUBLE,
            active_buses  INT,
            total_pings   INT,
            door_events   INT
        )
        PARTITIONED BY (period_date STRING)
        STORED AS PARQUET
        LOCATION '{OUTPUT_PATH}'
        TBLPROPERTIES ("parquet.compression"="SNAPPY")
        """
    )
    spark.sql(f"MSCK REPAIR TABLE {OUTPUT_TABLE}")


def main() -> None:
    spark = get_spark("W4_B_BR3_BusRouteStats")

    df_raw = _read_waypoints(spark)
    log_step("Normalizing waypoint columns")
    df_norm = normalize_waypoints(df_raw)

    log_step("Aggregating route velocity & performance stats")
    df_out = aggregate_routes(df_norm)

    log_step(f"Writing output to {OUTPUT_PATH}")
    write_parquet(df_out, OUTPUT_PATH, partition_by=["period_date"])

    log_step("Refreshing Hive table")
    refresh_hive_table(spark)

    df_out.orderBy(F.desc("period_date"), F.desc("total_pings")).show(20, truncate=False)

    print("[br3_route_optimization_data_preparation] Done.")
    spark.stop()


if __name__ == "__main__":
    main()
