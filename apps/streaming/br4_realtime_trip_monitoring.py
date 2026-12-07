"""
BR4 — Real-time Bus Telemetry Anomaly Monitoring (Spark Structured Streaming).

Canonical schema (`ddl/create_tables.hql` -> `bus_db.bus_event`):
  event_id, vehicle, route_id, route_no, event_type, event_timestamp (BIGINT us),
  speed_kmh, longitude, latitude, anomaly_flag (INT 0/1), alert_type, severity,
  stream_watermark (BIGINT us)

Input: Kafka topic `bus.br4.waypoints` (JSON waypoints replayed from data/archive).

Rules (per-vehicle state via applyInPandasWithState, 10-min watermark):
  - out_of_bounds : coordinates outside HCMC ([106.30, 107.10], [10.30, 11.20])
  - speeding      : speed_kmh > 60 km/h (high if > 80 km/h)
  - prolonged_idle: gap > 20 min between pings OR continuous speed <= 1 km/h with ignition=1 > 10 min
  - none          : normal telemetry ping

Run:
    docker exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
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
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from pipeline.pipeline_utils import get_spark, log_step  # noqa: E402

DB = "bus_db"
OUTPUT_TABLE = f"{DB}.bus_event"

OUTPUT_PATH = "hdfs://namenode:9000/bus/stream/bus_event"
CHECKPOINT_PATH = "hdfs://namenode:9000/bus/checkpoints/br4"

KAFKA_BOOTSTRAP = "kafka:9092"
KAFKA_TOPIC = "bus.br4.waypoints"
KAFKA_STARTING_OFFSETS = os.environ.get("KAFKA_STARTING_OFFSETS", "earliest")
KAFKA_MAX_OFFSETS_PER_TRIGGER = os.environ.get("KAFKA_MAX_OFFSETS_PER_TRIGGER", "5000")

WATERMARK_DELAY = "10 minutes"
WM_LAG_US = 10 * 60 * 1_000_000

HCMC_LON_MIN, HCMC_LON_MAX = 106.30, 107.10
HCMC_LAT_MIN, HCMC_LAT_MAX = 10.30, 11.20
SPEEDING_KMH = 60.0
SPEEDING_HIGH_KMH = 80.0
IDLE_GAP_US = 20 * 60 * 1_000_000
IDLE_STOP_US = 10 * 60 * 1_000_000

WAYPOINT_SCHEMA = StructType(
    [
        StructField("vehicle", StringType(), True),
        StructField("route_id", IntegerType(), True),
        StructField("route_no", StringType(), True),
        StructField("driver", StringType(), True),
        StructField("event_timestamp", TimestampType(), True),
        StructField("longitude", DoubleType(), True),
        StructField("latitude", DoubleType(), True),
        StructField("speed_kmh", DoubleType(), True),
        StructField("ignition", IntegerType(), True),
        StructField("aircon", IntegerType(), True),
        StructField("door_up", IntegerType(), True),
        StructField("door_down", IntegerType(), True),
    ]
)

# State per vehicle: (last_ping_us, idle_since_us)
STATE_SCHEMA = StructType(
    [
        StructField("last_ping_us", LongType(), False),
        StructField("idle_since_us", LongType(), False),
    ]
)

PARTIAL_EVENT_SCHEMA = StructType(
    [
        StructField("vehicle", StringType(), False),
        StructField("route_id", IntegerType(), False),
        StructField("route_no", StringType(), False),
        StructField("event_type", StringType(), False),
        StructField("event_timestamp", LongType(), False),
        StructField("speed_kmh", DoubleType(), False),
        StructField("longitude", DoubleType(), False),
        StructField("latitude", DoubleType(), False),
        StructField("anomaly_flag", IntegerType(), False),
        StructField("alert_type", StringType(), False),
        StructField("severity", StringType(), False),
        StructField("stream_watermark", LongType(), False),
    ]
)


def bus_events_fn(key, pdf_iter, state):
    vehicle = str(key[0])
    pdfs = [p for p in pdf_iter if len(p) > 0]
    if not pdfs:
        if state.hasTimedOut:
            state.remove()
        return iter(())

    pdf = pd.concat(pdfs, ignore_index=True)
    if len(pdf) == 0:
        return iter(())

    pdf = pdf.sort_values("event_us", kind="mergesort")

    opt = state.getOption() if callable(getattr(state, "getOption", None)) else state.getOption
    last_ping_us = int(opt[0]) if opt is not None else -1
    idle_since_us = int(opt[1]) if opt is not None else -1

    rows: list[dict] = []
    for _, row in pdf.iterrows():
        ts_us = int(row["event_us"])
        route_id = int(row["route_id"]) if pd.notna(row["route_id"]) else -1
        route_no = str(row["route_no"]) if pd.notna(row["route_no"]) else "UNKNOWN"
        lon = float(row["longitude"])
        lat = float(row["latitude"])
        spd = float(row["speed_kmh"]) if pd.notna(row["speed_kmh"]) else 0.0
        ign = int(row["ignition"]) if pd.notna(row["ignition"]) else 0

        if spd <= 1.0 and ign == 1:
            if idle_since_us < 0:
                idle_since_us = ts_us
        else:
            idle_since_us = -1

        in_bounds = (HCMC_LON_MIN <= lon <= HCMC_LON_MAX) and (HCMC_LAT_MIN <= lat <= HCMC_LAT_MAX)
        gap_idle = last_ping_us >= 0 and (ts_us - last_ping_us) > IDLE_GAP_US
        stopped_idle = idle_since_us >= 0 and (ts_us - idle_since_us) > IDLE_STOP_US

        if not in_bounds:
            ev_type = "geo_alert"
            alert = "out_of_bounds"
            anom = 1
            sev = "high"
        elif spd > SPEEDING_KMH:
            ev_type = "speed_alert"
            alert = "speeding"
            anom = 1
            sev = "high" if spd > SPEEDING_HIGH_KMH else "medium"
        elif gap_idle or stopped_idle:
            ev_type = "idle_alert"
            alert = "prolonged_idle"
            anom = 1
            sev = "medium"
        else:
            ev_type = "waypoint"
            alert = "none"
            anom = 0
            sev = "low"

        rows.append(
            {
                "vehicle": vehicle,
                "route_id": route_id,
                "route_no": route_no,
                "event_type": ev_type,
                "event_timestamp": ts_us,
                "speed_kmh": spd,
                "longitude": lon,
                "latitude": lat,
                "anomaly_flag": anom,
                "alert_type": alert,
                "severity": sev,
                "stream_watermark": ts_us - WM_LAG_US,
            }
        )
        last_ping_us = ts_us

    state.update((last_ping_us, idle_since_us))
    yield pd.DataFrame(rows)


def prepare_stream_df(raw: DataFrame) -> DataFrame:
    return (
        raw.filter(
            F.col("vehicle").isNotNull()
            & F.col("event_timestamp").isNotNull()
            & F.col("longitude").isNotNull()
            & F.col("latitude").isNotNull()
        )
        .withColumn("event_us", F.unix_micros("event_timestamp"))
        .select(
            "vehicle",
            "route_id",
            "route_no",
            "event_timestamp",
            "event_us",
            "longitude",
            "latitude",
            "speed_kmh",
            "ignition",
        )
    )


def build_bus_events(df: DataFrame) -> DataFrame:
    return df.groupBy("vehicle").applyInPandasWithState(
        bus_events_fn,
        outputStructType=PARTIAL_EVENT_SCHEMA,
        stateStructType=STATE_SCHEMA,
        outputMode="Append",
        timeoutConf=GroupStateTimeout.NoTimeout,
    )


def add_event_id(df: DataFrame) -> DataFrame:
    return df.select(
        F.xxhash64("vehicle", "event_type", "event_timestamp")
        .cast("bigint")
        .alias("event_id"),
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
    )


def ensure_hive_table(spark) -> None:
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB}")
    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS {OUTPUT_TABLE} (
            event_id         BIGINT,
            vehicle          STRING,
            route_id         INT,
            route_no         STRING,
            event_type       STRING,
            event_timestamp  BIGINT,
            speed_kmh        DOUBLE,
            longitude        DOUBLE,
            latitude         DOUBLE,
            anomaly_flag     INT,
            alert_type       STRING,
            severity         STRING,
            stream_watermark BIGINT
        )
        STORED AS PARQUET
        LOCATION '{OUTPUT_PATH}'
        TBLPROPERTIES ("parquet.compression"="SNAPPY")
        """
    )


def main() -> None:
    spark = get_spark("W5_BR4_RealtimeBusMonitoring")

    log_step(f"Reading waypoint stream (Kafka): {KAFKA_TOPIC} @ {KAFKA_BOOTSTRAP}")
    kafka_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", KAFKA_STARTING_OFFSETS)
        .option("maxOffsetsPerTrigger", KAFKA_MAX_OFFSETS_PER_TRIGGER)
        .load()
    )
    raw_stream = (
        kafka_stream.select(F.from_json(F.col("value").cast("string"), WAYPOINT_SCHEMA).alias("j"))
        .select("j.*")
    )

    wm = raw_stream.withWatermark("event_timestamp", WATERMARK_DELAY)
    prepared = prepare_stream_df(wm)
    partial_events = build_bus_events(prepared)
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
