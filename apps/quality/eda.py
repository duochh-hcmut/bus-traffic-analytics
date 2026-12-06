"""
Exploratory Data Analysis (EDA) on the cleaned HCMC Bus GPS dataset.

Analyses:
  1. Record count summary by Year-Month
  2. Numeric column statistics (longitude, latitude, speed_kmh)
  3. Speed distribution buckets (km/h)
  4. Telemetry flags summary (ignition, aircon, door_up, door_down)
  5. Ping activity by hour of day
  6. Ping activity by day of week
  7. Top 10 busiest bus routes
  8. Top 10 most active vehicles

Parquet summaries are written to hdfs://namenode:9000/bus/eda/.

Run:
    docker exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark/apps/quality/eda.py
"""

from __future__ import annotations

import sys
from pathlib import Path

_APPS_ROOT = Path(__file__).resolve().parent.parent
if str(_APPS_ROOT) not in sys.path:
    sys.path.insert(0, str(_APPS_ROOT))

from pyspark.sql import functions as F

from pipeline.pipeline_utils import get_spark, log_step, write_parquet

CLEANED_PATH = "hdfs://namenode:9000/bus/cleaned"
EDA_OUT = "hdfs://namenode:9000/bus/eda"


def section(title: str) -> None:
    print(f"\n{'─' * 60}")
    print(f"  {title}")
    print('─' * 60)


def main() -> None:
    spark = get_spark("W2_C_BusEDA")

    log_step("Loading cleaned bus dataset...")
    df = spark.read.parquet(CLEANED_PATH)
    df = df.withColumn("event_timestamp", F.timestamp_micros(F.col("ping_timestamp")))
    df.cache()
    total = df.count()
    print(f"  Total rows: {total:,}")

    # ── 1. Record count by Year-Month ─────────────────────────────────────────
    section("1. Record count by Year-Month")
    monthly = (
        df.groupBy("year", "month")
        .agg(
            F.count("*").alias("ping_count"),
            F.countDistinct("vehicle").alias("unique_vehicles"),
            F.countDistinct("route_no").alias("unique_routes"),
        )
        .orderBy("year", "month")
    )
    monthly.show(36, truncate=False)
    write_parquet(monthly, f"{EDA_OUT}/monthly_counts")

    # ── 2. Numeric statistics ─────────────────────────────────────────────────
    section("2. Numeric Column Statistics")
    df.select(["longitude", "latitude", "speed_kmh"]).summary(
        "count", "mean", "stddev", "min", "25%", "50%", "75%", "max"
    ).show(truncate=False)

    # ── 3. Speed distribution ─────────────────────────────────────────────────
    section("3. Speed Distribution (km/h)")
    speed_buckets = (
        df.select(
            F.when(F.col("speed_kmh") == 0, "0 (stopped)")
            .when(F.col("speed_kmh") < 10, "0-10 km/h")
            .when(F.col("speed_kmh") < 25, "10-25 km/h")
            .when(F.col("speed_kmh") < 40, "25-40 km/h")
            .when(F.col("speed_kmh") < 60, "40-60 km/h")
            .otherwise(">= 60 km/h")
            .alias("speed_bucket")
        )
        .groupBy("speed_bucket")
        .count()
        .orderBy("speed_bucket")
    )
    speed_buckets.show(truncate=False)
    write_parquet(speed_buckets, f"{EDA_OUT}/speed_distribution")

    # ── 4. Telemetry flags summary ────────────────────────────────────────────
    section("4. Telemetry Flags Summary")
    flags = df.select(
        F.sum(F.coalesce("ignition", F.lit(0))).alias("ignition_on_pings"),
        F.sum(F.coalesce("aircon", F.lit(0))).alias("aircon_on_pings"),
        F.sum(F.coalesce("working", F.lit(0))).alias("working_pings"),
        F.sum(F.coalesce("door_up", F.lit(0))).alias("door_up_pings"),
        F.sum(F.coalesce("door_down", F.lit(0))).alias("door_down_pings"),
    )
    flags.show(truncate=False)

    # ── 5. Activity by hour of day ────────────────────────────────────────────
    section("5. Ping Activity by Hour of Day")
    hourly = (
        df.withColumn("hour", F.hour("event_timestamp"))
        .groupBy("hour")
        .agg(
            F.count("*").alias("ping_count"),
            F.countDistinct("vehicle").alias("active_vehicles"),
            F.round(F.mean("speed_kmh"), 2).alias("avg_speed_kmh"),
        )
        .orderBy("hour")
    )
    hourly.show(24, truncate=False)
    write_parquet(hourly, f"{EDA_OUT}/hourly_activity")

    # ── 6. Activity by day of week ────────────────────────────────────────────
    section("6. Ping Activity by Day of Week (1=Sun, 7=Sat)")
    dow_labels = {1: "Sun", 2: "Mon", 3: "Tue", 4: "Wed", 5: "Thu", 6: "Fri", 7: "Sat"}
    dow_map = F.create_map(
        *[item for pair in [(F.lit(k), F.lit(v)) for k, v in dow_labels.items()] for item in pair]
    )
    daily = (
        df.withColumn("dow", F.dayofweek("event_timestamp"))
        .withColumn("day_name", dow_map[F.col("dow")])
        .groupBy("dow", "day_name")
        .agg(F.count("*").alias("ping_count"))
        .orderBy("dow")
    )
    daily.show(truncate=False)
    write_parquet(daily, f"{EDA_OUT}/dow_activity")

    # ── 7. Top 10 busiest routes ──────────────────────────────────────────────
    section("7. Top 10 Busiest Bus Routes")
    top_routes = (
        df.groupBy("route_id", "route_no")
        .agg(
            F.count("*").alias("ping_count"),
            F.countDistinct("vehicle").alias("active_buses"),
            F.round(F.mean("speed_kmh"), 2).alias("avg_speed_kmh"),
        )
        .orderBy(F.desc("ping_count"))
        .limit(10)
    )
    top_routes.show(truncate=False)
    write_parquet(top_routes, f"{EDA_OUT}/top_routes")

    # ── 8. Top 10 most active vehicles ────────────────────────────────────────
    section("8. Top 10 Most Active Vehicles")
    top_vehicles = (
        df.groupBy("vehicle", "route_no")
        .agg(
            F.count("*").alias("ping_count"),
            F.round(F.mean("speed_kmh"), 2).alias("avg_speed_kmh"),
        )
        .orderBy(F.desc("ping_count"))
        .limit(10)
    )
    top_vehicles.show(truncate=False)
    write_parquet(top_vehicles, f"{EDA_OUT}/top_vehicles")

    section("EDA Complete")
    print(f"  EDA summaries saved to {EDA_OUT}/")

    df.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
