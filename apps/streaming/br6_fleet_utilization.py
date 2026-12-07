"""
BR6 — Real-time Bus Fleet Utilization (Spark Structured Streaming).

Canonical schema (`ddl/create_tables.hql` -> `bus_db.fleet_status`):
  fleet_id, route_id, route_no, window_start, window_end, active_count,
  idle_count, total_buses, active_pct, idle_pct

Input: Kafka topic `bus.br6.fleet_status` (from simulator).
Tumbling 1-minute windows per route; watermark 10 minutes.

Run:
    docker exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark/apps/streaming/br6_fleet_utilization.py
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

_APPS_ROOT = Path(__file__).resolve().parent.parent
if str(_APPS_ROOT) not in sys.path:
    sys.path.insert(0, str(_APPS_ROOT))

from pyspark.sql import DataFrame  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import IntegerType, StringType, StructField, StructType, TimestampType  # noqa: E402

from pipeline.pipeline_utils import get_spark, log_step  # noqa: E402

DB = "bus_db"
OUTPUT_TABLE = f"{DB}.fleet_status"

OUTPUT_PATH = "hdfs://namenode:9000/bus/stream/fleet_status"
CHECKPOINT_PATH = "hdfs://namenode:9000/bus/checkpoints/br6"

KAFKA_BOOTSTRAP = "kafka:9092"
KAFKA_TOPIC = "bus.br6.fleet_status"
KAFKA_STARTING_OFFSETS = os.environ.get("KAFKA_STARTING_OFFSETS", "earliest")
KAFKA_MAX_OFFSETS_PER_TRIGGER = os.environ.get("KAFKA_MAX_OFFSETS_PER_TRIGGER", "5000")

WINDOW_DURATION = "1 minute"
WATERMARK_DELAY = "1 minute"

EVENT_SCHEMA = StructType(
    [
        StructField("route_id", IntegerType(), True),
        StructField("route_no", StringType(), True),
        StructField("vehicle", StringType(), True),
        StructField("event_timestamp", TimestampType(), True),
        StructField("status", StringType(), True),
    ]
)


def normalize_events(df: DataFrame) -> DataFrame:
    st = F.lower(F.trim(F.col("status")))
    return (
        df.select(
            F.col("route_id").cast("int").alias("route_id"),
            F.col("route_no").cast("string").alias("route_no"),
            F.col("vehicle").cast("string").alias("vehicle"),
            F.col("event_timestamp").cast("timestamp").alias("event_timestamp"),
            st.alias("status"),
        )
        .filter(
            F.col("route_id").isNotNull()
            & F.col("route_no").isNotNull()
            & F.col("event_timestamp").isNotNull()
            & F.col("status").isin(F.lit("active"), F.lit("idle"))
        )
    )


def compute_fleet_status(df: DataFrame) -> DataFrame:
    agg = (
        df.withWatermark("event_timestamp", WATERMARK_DELAY)
        .groupBy(
            F.window("event_timestamp", WINDOW_DURATION).alias("w"),
            F.col("route_id"),
            F.col("route_no"),
        )
        .agg(
            F.sum(F.when(F.col("status") == F.lit("active"), 1).otherwise(0))
            .cast("int")
            .alias("active_count"),
            F.sum(F.when(F.col("status") == F.lit("idle"), 1).otherwise(0))
            .cast("int")
            .alias("idle_count"),
        )
    )

    agg = agg.withColumn("total_buses", F.col("active_count") + F.col("idle_count"))

    active_pct = (
        F.when(F.col("total_buses") > 0, F.col("active_count").cast("double") / F.col("total_buses"))
        .otherwise(F.lit(0.0))
        .cast("double")
    )
    idle_pct = (
        F.when(F.col("total_buses") > 0, F.col("idle_count").cast("double") / F.col("total_buses"))
        .otherwise(F.lit(0.0))
        .cast("double")
    )

    window_start_us = F.unix_micros(F.col("w.start")).cast("bigint")
    window_end_us = F.unix_micros(F.col("w.end")).cast("bigint")

    return (
        agg.withColumn("active_pct", active_pct)
        .withColumn("idle_pct", idle_pct)
        .withColumn("window_start", window_start_us)
        .withColumn("window_end", window_end_us)
        .withColumn("fleet_id", F.xxhash64("route_id", "route_no", "window_start", "window_end").cast("bigint"))
        .select(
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
        )
    )


def ensure_hive_table(spark) -> None:
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB}")
    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS {OUTPUT_TABLE} (
            fleet_id     BIGINT,
            route_id     INT,
            route_no     STRING,
            window_start BIGINT,
            window_end   BIGINT,
            active_count INT,
            idle_count   INT,
            total_buses  INT,
            active_pct   DOUBLE,
            idle_pct     DOUBLE
        )
        STORED AS PARQUET
        LOCATION '{OUTPUT_PATH}'
        TBLPROPERTIES ("parquet.compression"="SNAPPY")
        """
    )


def main() -> None:
    spark = get_spark("W5_BR6_BusFleetUtilization")

    log_step(f"Reading fleet status stream (Kafka): {KAFKA_TOPIC} @ {KAFKA_BOOTSTRAP}")
    kafka_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", KAFKA_STARTING_OFFSETS)
        .option("maxOffsetsPerTrigger", KAFKA_MAX_OFFSETS_PER_TRIGGER)
        .load()
    )
    raw_stream = (
        kafka_stream.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("j"))
        .select("j.*")
    )

    log_step("Normalizing events (active | idle only)")
    events = normalize_events(raw_stream)

    log_step("Computing 1-minute windowed utilization per route")
    fleet_df = compute_fleet_status(events)

    log_step("Ensuring Hive external table exists")
    ensure_hive_table(spark)

    log_step(f"Starting streaming write to {OUTPUT_PATH}")
    query = (
        fleet_df.writeStream.format("parquet")
        .outputMode("append")
        .option("path", OUTPUT_PATH)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .start()
    )

    log_step("BR6 streaming job running (Ctrl+C to stop).")
    query.awaitTermination()


if __name__ == "__main__":
    main()
