"""
BR5 (aligned to schema)
Dynamic Surge Pricing Trigger (Spark Structured Streaming).

See `ddl/create_tables.hql` table `taxi_db.surge_zone` for the canonical schema.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

# spark-submit only adds the script dir to sys.path — `pipeline` lives under apps/
_APPS_ROOT = Path(__file__).resolve().parent.parent
if str(_APPS_ROOT) not in sys.path:
    sys.path.insert(0, str(_APPS_ROOT))

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    StructField,
    StructType,
    TimestampType,
)

from pipeline.pipeline_utils import get_spark, log_step

DB = "taxi_db"
OUTPUT_TABLE = f"{DB}.surge_zone"

OUTPUT_PATH = "hdfs://namenode:9000/taxi/stream/surge_zone"
CHECKPOINT_PATH = "hdfs://namenode:9000/taxi/checkpoints/br5"

KAFKA_BOOTSTRAP = "kafka:9092"
KAFKA_TOPIC = "taxi.br5.requests"
KAFKA_STARTING_OFFSETS = os.environ.get("KAFKA_STARTING_OFFSETS", "earliest")

WINDOW_DURATION = "5 minutes"
WATERMARK_DELAY = "10 minutes"
SURGE_THRESHOLD = 1.5

EVENT_SCHEMA = StructType(
    [
        StructField("zone_id", IntegerType(), True),
        StructField("pickup_zone", IntegerType(), True),
        StructField("event_timestamp", TimestampType(), True),
        StructField("request_timestamp", TimestampType(), True),
        StructField("driver_available", BooleanType(), True),
    ]
)


def normalize_events(df: DataFrame) -> DataFrame:
    ts = F.coalesce(F.col("event_timestamp"), F.col("request_timestamp")).cast("timestamp")
    zone = F.coalesce(F.col("zone_id"), F.col("pickup_zone")).cast("int")
    avail = F.col("driver_available").cast("boolean")
    return (
        df.select(zone.alias("zone_id"), ts.alias("event_timestamp"), avail.alias("driver_available"))
        .filter(F.col("zone_id").isNotNull() & F.col("event_timestamp").isNotNull())
    )


def compute_surge(df: DataFrame) -> DataFrame:
    agg = (
        df.withWatermark("event_timestamp", WATERMARK_DELAY)
        .groupBy(F.window("event_timestamp", WINDOW_DURATION).alias("w"), F.col("zone_id"))
        .agg(
            F.count(F.lit(1)).cast("int").alias("demand_count"),
            F.sum(F.when(F.col("driver_available") == F.lit(True), 1).otherwise(0)).cast("int").alias("supply_count"),
        )
    )

    ratio = (
        F.col("demand_count")
        / F.when(F.col("supply_count") > 0, F.col("supply_count")).otherwise(F.lit(1))
    ).cast("double")

    trigger_flag = (ratio > F.lit(SURGE_THRESHOLD)).cast("boolean")
    surge_multiplier = (
        F.when(trigger_flag, F.least(F.round(ratio, 2), F.lit(3.0))).otherwise(F.lit(1.0))
    ).cast("double")

    window_start_us = F.unix_micros(F.col("w.start")).cast("bigint")
    window_end_us = F.unix_micros(F.col("w.end")).cast("bigint")

    return (
        agg.withColumn("demand_supply_ratio", ratio)
        .withColumn("trigger_flag", trigger_flag)
        .withColumn("surge_multiplier", surge_multiplier)
        .withColumn("window_start", window_start_us)
        .withColumn("window_end", window_end_us)
        .withColumn("surge_id", F.xxhash64("zone_id", "window_start", "window_end").cast("bigint"))
        .select(
            "surge_id",
            "zone_id",
            "window_start",
            "window_end",
            "demand_count",
            "supply_count",
            "demand_supply_ratio",
            "surge_multiplier",
            "trigger_flag",
        )
    )


def ensure_hive_table(spark) -> None:
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB}")
    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS {OUTPUT_TABLE} (
            surge_id BIGINT,
            zone_id INT,
            window_start BIGINT,
            window_end BIGINT,
            demand_count INT,
            supply_count INT,
            demand_supply_ratio DOUBLE,
            surge_multiplier DOUBLE,
            trigger_flag BOOLEAN
        )
        STORED AS PARQUET
        LOCATION '{OUTPUT_PATH}'
        """
    )


def main() -> None:
    spark = get_spark("W5_BR5_DynamicSurgePricing")

    log_step(f"Reading request stream (Kafka): {KAFKA_TOPIC} @ {KAFKA_BOOTSTRAP}")
    kafka_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", KAFKA_STARTING_OFFSETS)
        .load()
    )
    raw_stream = (
        kafka_stream.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("j"))
        .select("j.*")
    )

    log_step("Normalizing event schema")
    events = normalize_events(raw_stream)

    log_step("Computing windowed surge metrics")
    surge_df = compute_surge(events)

    log_step("Ensuring Hive external table exists")
    ensure_hive_table(spark)

    log_step(f"Starting streaming write to {OUTPUT_PATH}")
    query = (
        surge_df.writeStream.format("parquet")
        .outputMode("append")
        .option("path", OUTPUT_PATH)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .start()
    )

    log_step("BR5 streaming job running (Ctrl+C to stop).")
    query.awaitTermination()


if __name__ == "__main__":
    main()

