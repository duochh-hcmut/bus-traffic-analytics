"""
BR1 (Batch) — Route Ping Density / Demand Heatmap Analysis.

Canonical schema (`ddl/create_tables.hql` -> `bus_db.demand_heatmap`):
  heatmap_id     BIGINT
  route_id       INT
  route_no       STRING
  hour_slot      INT
  ping_count     INT
  unique_buses   INT
  demand_density DOUBLE
  period_date    STRING (partition, YYYY-MM-DD)

Sources:
  - Cleaned waypoints: bus_db.bus_waypoint_cleaned (hdfs://namenode:9000/bus/cleaned)

Run:
    docker exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark/apps/batch/br1_demand_heatmap.py
"""

from __future__ import annotations

import sys
from pathlib import Path

_APPS_ROOT = Path(__file__).resolve().parent.parent
if str(_APPS_ROOT) not in sys.path:
    sys.path.insert(0, str(_APPS_ROOT))

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from pipeline.pipeline_utils import get_spark, log_step, write_parquet

# ── Constants ─────────────────────────────────────────────────────────────────
DB_NAME = "bus_db"

INPUT_TABLE = f"{DB_NAME}.bus_waypoint_cleaned"
FALLBACK_PATH = "hdfs://namenode:9000/bus/cleaned"

OUTPUT_PATH = "hdfs://namenode:9000/bus/batch/demand_heatmap"
OUTPUT_TABLE = f"{DB_NAME}.demand_heatmap"


def _read_waypoints(spark) -> DataFrame:
    try:
        log_step(f"Reading cleaned waypoints from Hive: {INPUT_TABLE}")
        return spark.table(INPUT_TABLE)
    except Exception as exc:
        log_step(f"WARNING: Hive table read failed ({exc}); falling back to {FALLBACK_PATH}")
        return spark.read.parquet(FALLBACK_PATH)


def normalize_waypoint_columns(df: DataFrame) -> DataFrame:
    if "ping_timestamp" not in df.columns:
        raise ValueError("Missing ping_timestamp column.")

    ping_ts = F.when(
        F.col("ping_timestamp").cast("string").rlike("^[0-9]+$"),
        F.timestamp_micros(F.col("ping_timestamp").cast("long")),
    ).otherwise(F.col("ping_timestamp").cast("timestamp"))

    return (
        df.withColumn("ping_ts", ping_ts)
        .withColumn("route_id", F.col("route_id").cast("int"))
        .withColumn("route_no", F.col("route_no").cast("string"))
        .withColumn("vehicle", F.col("vehicle").cast("string"))
        .filter(
            F.col("ping_ts").isNotNull()
            & F.col("route_id").isNotNull()
            & F.col("route_no").isNotNull()
            & F.col("vehicle").isNotNull()
        )
    )


def aggregate_demand(df_wp: DataFrame) -> DataFrame:
    return (
        df_wp.groupBy(
            F.col("route_id"),
            F.col("route_no"),
            F.date_format("ping_ts", "yyyy-MM-dd").alias("period_date"),
            F.hour("ping_ts").cast("int").alias("hour_slot"),
        )
        .agg(
            F.count(F.lit(1)).cast("int").alias("ping_count"),
            F.countDistinct("vehicle").cast("int").alias("unique_buses"),
        )
        .filter(F.col("hour_slot").between(0, 23))
    )


def add_demand_density(df: DataFrame) -> DataFrame:
    """Normalize ping_count by the day's max ping_count (range [0, 1])."""
    w = Window.partitionBy("period_date")
    denom = F.greatest(F.max("ping_count").over(w), F.lit(1))
    return (
        df.withColumn("demand_density", F.round(F.col("ping_count") / denom, 6).cast("double"))
        .withColumn(
            "heatmap_id",
            F.xxhash64("route_id", "route_no", "period_date", "hour_slot").cast("bigint"),
        )
        .select(
            "heatmap_id",
            "route_id",
            "route_no",
            "hour_slot",
            "ping_count",
            "unique_buses",
            "demand_density",
            "period_date",
        )
    )


def refresh_hive_table(spark) -> None:
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB_NAME}")
    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS {OUTPUT_TABLE} (
            heatmap_id     BIGINT,
            route_id       INT,
            route_no       STRING,
            hour_slot      INT,
            ping_count     INT,
            unique_buses   INT,
            demand_density DOUBLE
        )
        PARTITIONED BY (period_date STRING)
        STORED AS PARQUET
        LOCATION '{OUTPUT_PATH}'
        TBLPROPERTIES ("parquet.compression"="SNAPPY")
        """
    )
    spark.sql(f"MSCK REPAIR TABLE {OUTPUT_TABLE}")


def main() -> None:
    spark = get_spark("W3_B_BR1_BusDemandHeatmap")

    df_raw = _read_waypoints(spark)
    log_step("Normalizing waypoint columns")
    df_norm = normalize_waypoint_columns(df_raw)

    log_step("Aggregating demand (route, date, hour)")
    df_agg = aggregate_demand(df_norm)

    log_step("Computing demand density")
    df_out = add_demand_density(df_agg)

    log_step(f"Writing Parquet output: {OUTPUT_PATH}")
    write_parquet(df_out, OUTPUT_PATH, partition_by=["period_date"])

    log_step("Refreshing Hive external table")
    refresh_hive_table(spark)

    log_step("Preview top rows")
    df_out.orderBy(F.col("period_date").desc(), F.col("ping_count").desc()).show(20, truncate=False)

    print("[br1_demand_heatmap] Done.")
    spark.stop()


if __name__ == "__main__":
    main()
