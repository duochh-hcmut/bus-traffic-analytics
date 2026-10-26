"""
BR4 — Real-time trip monitoring (Spark Structured Streaming).

Canonical schema: `ddl/create_tables.hql` → `taxi_db.trip_event`.

Input: Kafka topic taxi.br4.trips_completed
(one completed trip per record; timestamps as ISO strings).

Rules (docs/database_schema.md + plan):
  - Watermark 10 minutes on pickup_datetime
  - long_trip: duration > 60 minutes
  - idle: gap > 20 minutes between previous dropoff and next pickup (same pickup_zone_id)
  - long_route (plan): trip_distance > 100 miles (TLC miles)

Idle + per-trip events use applyInPandasWithState (cross-batch state per zone).

Run:
    docker exec spark-master /opt/spark/bin/spark-submit \\
        --master spark://spark-master:7077 \\
        /opt/spark/apps/streaming/br4_realtime_trip_monitoring.py
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

_APPS_ROOT = Path(__file__).resolve().parent.parent
if str(_APPS_ROOT) not in sys.path:
    sys.path.insert(0, str(_APPS_ROOT))

import pandas as pd  # noqa: E402
from pyspark.sql import DataFrame  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.streaming.state import GroupStateTimeout  # noqa: E402
from pyspark.sql.types import (  # noqa: E402
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from pipeline.pipeline_utils import get_spark, log_step  # noqa: E402

DB = "taxi_db"
OUTPUT_TABLE = f"{DB}.trip_event"

OUTPUT_PATH = "hdfs://namenode:9000/taxi/stream/trip_event"
CHECKPOINT_PATH = "hdfs://namenode:9000/taxi/checkpoints/br4"

KAFKA_BOOTSTRAP = "kafka:9092"
KAFKA_TOPIC = "taxi.br4.trips_completed"
KAFKA_STARTING_OFFSETS = os.environ.get("KAFKA_STARTING_OFFSETS", "earliest")

WATERMARK_DELAY = "10 minutes"

# Thresholds
LONG_TRIP_MIN = 60.0
LONG_TRIP_HIGH_MIN = 120.0
IDLE_GAP_MIN = 20.0
LONG_ROUTE_MI = 100.0
LONG_ROUTE_HIGH_MI = 150.0
WM_LAG_US = 10 * 60 * 1_000_000  # 10 minutes in microseconds (stream_watermark column)

TRIP_SCHEMA = StructType(
    [
        StructField("trip_id", LongType(), True),
        StructField("pickup_datetime", TimestampType(), True),
        StructField("dropoff_datetime", TimestampType(), True),
        StructField("pickup_zone_id", LongType(), True),
        StructField("dropoff_zone_id", LongType(), True),
        StructField("trip_distance", DoubleType(), True),
    ]
)

# Pandas state: last completed dropoff time (epoch microseconds) per pickup_zone_id
STATE_SCHEMA = StructType([StructField("last_dropoff_us", LongType(), False)])

# Rows before event_id (added in Spark)
PARTIAL_EVENT_SCHEMA = StructType(
    [
        StructField("trip_id", LongType(), False),
        StructField("event_type", StringType(), False),
        StructField("event_timestamp", LongType(), False),
        StructField("anomaly_flag", BooleanType(), False),
        StructField("alert_type", StringType(), False),
        StructField("severity", StringType(), False),
        StructField("stream_watermark", LongType(), False),
    ]
)


def trip_events_fn(_key, pdf_iter, state):
    """
    key: (pickup_zone_id,)
    Emit optional idle (start) row, then an end row per trip. State holds last dropoff µs.
    """
    idle_gap_us = int(IDLE_GAP_MIN * 60 * 1_000_000)

    pdfs = [p for p in pdf_iter if len(p) > 0]

    if not pdfs:
        if state.hasTimedOut:
            state.remove()
        return iter(())

    pdf = pd.concat(pdfs, ignore_index=True)
    if len(pdf) == 0:
        return iter(())

    pdf = pdf.sort_values("pickup_us", kind="mergesort")

    opt = state.getOption() if callable(getattr(state, "getOption", None)) else state.getOption
    last_dropoff = int(opt[0]) if opt is not None else None

    rows: list[dict] = []

    for _, row in pdf.iterrows():
        tid = int(row["trip_id"])
        pu = int(row["pickup_us"])
        du = int(row["dropoff_us"])
        dist_val = row["trip_distance"]
        dist = float(dist_val) if pd.notna(dist_val) else 0.0

        if last_dropoff is not None and (pu - last_dropoff) > idle_gap_us:
            rows.append(
                {
                    "trip_id": tid,
                    "event_type": "start",
                    "event_timestamp": pu,
                    "anomaly_flag": True,
                    "alert_type": "idle",
                    "severity": "medium",
                    "stream_watermark": pu - WM_LAG_US,
                }
            )

        dur_min = (du - pu) / 1_000_000.0 / 60.0
        if dur_min > LONG_TRIP_MIN:
            alert = "long_trip"
            anomaly = True
            sev = "high" if dur_min > LONG_TRIP_HIGH_MIN else "medium"
        elif dist > LONG_ROUTE_MI:
            alert = "long_route"
            anomaly = True
            sev = "high" if dist > LONG_ROUTE_HIGH_MI else "medium"
        else:
            alert = "none"
            anomaly = False
            sev = "low"

        rows.append(
            {
                "trip_id": tid,
                "event_type": "end",
                "event_timestamp": du,
                "anomaly_flag": anomaly,
                "alert_type": alert,
                "severity": sev,
                "stream_watermark": pu - WM_LAG_US,
            }
        )

        last_dropoff = du

    state.update((last_dropoff,))
    yield pd.DataFrame(rows)


def prepare_stream_df(raw: DataFrame) -> DataFrame:
    return (
        raw.filter(
            F.col("trip_id").isNotNull()
            & F.col("pickup_datetime").isNotNull()
            & F.col("dropoff_datetime").isNotNull()
            & F.col("pickup_zone_id").isNotNull()
        )
        .withColumn("pickup_zone_id", F.col("pickup_zone_id").cast("long"))
        .withColumn("pickup_us", F.unix_micros("pickup_datetime"))
        .withColumn("dropoff_us", F.unix_micros("dropoff_datetime"))
        # Keep pickup_datetime so the query plan retains event-time watermark.
        .select(
            "pickup_zone_id",
            "trip_id",
            "pickup_datetime",
            "pickup_us",
            "dropoff_us",
            "trip_distance",
        )
    )


def build_trip_events(df: DataFrame) -> DataFrame:
    return df.groupBy("pickup_zone_id").applyInPandasWithState(
        trip_events_fn,
        outputStructType=PARTIAL_EVENT_SCHEMA,
        stateStructType=STATE_SCHEMA,
        outputMode="Append",
        timeoutConf=GroupStateTimeout.NoTimeout,
    )


def add_event_id(df: DataFrame) -> DataFrame:
    return df.select(
        F.xxhash64("trip_id", "event_type", "event_timestamp")
        .cast("long")
        .alias("event_id"),
        "trip_id",
        "event_type",
        "event_timestamp",
        "anomaly_flag",
        "alert_type",
        "severity",
        "stream_watermark",
    )


def ensure_hive_table(spark) -> None:
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB}")
    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS {OUTPUT_TABLE} (
            event_id BIGINT,
            trip_id BIGINT,
            event_type STRING,
            event_timestamp BIGINT,
            anomaly_flag BOOLEAN,
            alert_type STRING,
            severity STRING,
            stream_watermark BIGINT
        )
        STORED AS PARQUET
        LOCATION '{OUTPUT_PATH}'
        TBLPROPERTIES ("parquet.compression"="SNAPPY")
        """
    )


def main() -> None:
    spark = get_spark("W5_BR4_RealtimeTripMonitoring")

    log_step(f"Reading trip stream (Kafka): {KAFKA_TOPIC} @ {KAFKA_BOOTSTRAP}")
    kafka_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", KAFKA_STARTING_OFFSETS)
        .load()
    )
    raw_stream = (
        kafka_stream.select(F.from_json(F.col("value").cast("string"), TRIP_SCHEMA).alias("j"))
        .select("j.*")
    )

    wm = raw_stream.withWatermark("pickup_datetime", WATERMARK_DELAY)
    prepared = prepare_stream_df(wm)
    partial_events = build_trip_events(prepared)
    out = add_event_id(partial_events)

    log_step("Ensuring Hive external table exists")
    ensure_hive_table(spark)

    log_step(f"Starting streaming write to {OUTPUT_PATH}")
    query = (
        out.writeStream.format("parquet")
        .outputMode("append")
        .option("path", OUTPUT_PATH)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .start()
    )

    log_step("BR4 streaming job running (Ctrl+C to stop).")
    query.awaitTermination()


if __name__ == "__main__":
    main()
