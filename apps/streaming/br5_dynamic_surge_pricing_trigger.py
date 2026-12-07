"""
BR5 — Real-time Bus Bunching / Headway Monitoring (Spark Structured Streaming).

Canonical schema (`ddl/create_tables.hql` -> `bus_db.route_headway`):
  headway_id, route_id, route_no, window_start, window_end, active_buses,
  avg_speed_kmh, avg_headway_min, bunching_flag (INT 0/1)

Run:
    docker exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark/apps/streaming/br5_dynamic_surge_pricing_trigger.py
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

_APPS_ROOT = Path(__file__).resolve().parent.parent
if str(_APPS_ROOT) not in sys.path:
    sys.path.insert(0, str(_APPS_ROOT))

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from pipeline.pipeline_utils import get_spark, log_step

DB = "bus_db"
OUTPUT_TABLE = f"{DB}.route_headway"

OUTPUT_PATH = "hdfs://namenode:9000/bus/stream/route_headway"
CHECKPOINT_PATH = "hdfs://namenode:9000/bus/checkpoints/br5"

KAFKA_BOOTSTRAP = "kafka:9092"
KAFKA_TOPIC = "bus.br5.headway"
KAFKA_STARTING_OFFSETS = os.environ.get("KAFKA_STARTING_OFFSETS", "earliest")
KAFKA_MAX_OFFSETS_PER_TRIGGER = os.environ.get("KAFKA_MAX_OFFSETS_PER_TRIGGER", "5000")

WINDOW_DURATION = "5 minutes"
WINDOW_MINUTES = 5.0
WATERMARK_DELAY = "2 minutes"
BUNCHING_HEADWAY_MIN = 1.0
CONGESTION_SPEED_KMH = 8.0

EVENT_SCHEMA = StructType(
    [
        StructField("route_id", IntegerType(), True),
        StructField("route_no", StringType(), True),
        StructField("vehicle", StringType(), True),
        StructField("event_timestamp", TimestampType(), True),
        StructField("speed_kmh", DoubleType(), True),
    ]
)


def normalize_events(df: DataFrame) -> DataFrame:
    return (
        df.select(
            F.col("route_id").cast("int").alias("route_id"),
            F.col("route_no").cast("string").alias("route_no"),
            F.col("vehicle").cast("string").alias("vehicle"),
            F.col("event_timestamp").cast("timestamp").alias("event_timestamp"),
            F.coalesce(F.col("speed_kmh"), F.lit(0.0)).cast("double").alias("speed_kmh"),
        )
        .filter(
            F.col("route_id").isNotNull()
            & F.col("route_no").isNotNull()
            & F.col("vehicle").isNotNull()
            & F.col("event_timestamp").isNotNull()
        )
    )


def compute_headway(df: DataFrame) -> DataFrame:
    agg = (
        df.withWatermark("event_timestamp", WATERMARK_DELAY)
        .groupBy(
            F.window("event_timestamp", WINDOW_DURATION).alias("w"),
            F.col("route_id"),
            F.col("route_no"),
        )
        .agg(
            F.approx_count_distinct("vehicle").cast("int").alias("active_buses"),
            F.round(F.avg("speed_kmh"), 2).cast("double").alias("avg_speed_kmh"),
        )
    )

    avg_headway_min = F.round(
        F.lit(WINDOW_MINUTES) / F.greatest(F.col("active_buses"), F.lit(1)),
        2,
    ).cast("double")

    bunching_flag = (
        (F.col("active_buses") >= F.lit(2))
        & ((avg_headway_min < F.lit(BUNCHING_HEADWAY_MIN)) | (F.col("avg_speed_kmh") < F.lit(CONGESTION_SPEED_KMH)))
    ).cast("int")

    window_start_us = F.unix_micros(F.col("w.start")).cast("bigint")
    window_end_us = F.unix_micros(F.col("w.end")).cast("bigint")

    return (
        agg.withColumn("avg_headway_min", avg_headway_min)
        .withColumn("bunching_flag", bunching_flag)
        .withColumn("window_start", window_start_us)
        .withColumn("window_end", window_end_us)
        .withColumn("headway_id", F.xxhash64("route_id", "route_no", "window_start", "window_end").cast("bigint"))
        .select(
            "headway_id",
            "route_id",
            "route_no",
            "window_start",
            "window_end",
            "active_buses",
            "avg_speed_kmh",
            "avg_headway_min",
            "bunching_flag",
        )
    )


def ensure_hive_table(spark) -> None:
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB}")
    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS {OUTPUT_TABLE} (
            headway_id      BIGINT,
            route_id        INT,
            route_no        STRING,
            window_start    BIGINT,
            window_end      BIGINT,
            active_buses    INT,
            avg_speed_kmh   DOUBLE,
            avg_headway_min DOUBLE,
            bunching_flag   INT
        )
        STORED AS PARQUET
        LOCATION '{OUTPUT_PATH}'
        TBLPROPERTIES ("parquet.compression"="SNAPPY")
        """
    )


def main() -> None:
    spark = get_spark("W5_BR5_RouteHeadwayMonitoring")

    log_step(f"Reading headway stream (Kafka): {KAFKA_TOPIC} @ {KAFKA_BOOTSTRAP}")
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

    log_step("Normalizing event schema")
    events = normalize_events(raw_stream)

    log_step("Computing 5-minute windowed headway & bunching metrics")
    headway_df = compute_headway(events)

    log_step("Ensuring Hive external table exists")
    ensure_hive_table(spark)

    log_step(f"Starting streaming write to {OUTPUT_PATH}")
    query = (
        headway_df.writeStream.format("parquet")
        .outputMode("append")
        .option("path", OUTPUT_PATH)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .start()
    )

    log_step("BR5 streaming job running (Ctrl+C to stop).")
    query.awaitTermination()


if __name__ == "__main__":
    main()
