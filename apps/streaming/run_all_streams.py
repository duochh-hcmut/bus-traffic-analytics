"""
Unified streaming driver — runs BR4 + BR5 + BR6 in a SINGLE SparkSession.

Why this exists:
    Running 3 separate `spark-submit` processes starts 3 driver JVMs + demands
    3 separate executor slots from the worker. On Docker Desktop this
    over-subscribes RAM/CPU and causes heartbeat timeouts → executors die →
    HiveServer2 hangs → Streamlit loses its DB connection.

    Spark Structured Streaming supports multiple concurrent queries on the same
    SparkSession. Running all 3 BRs in one driver uses ~1/3 the RAM and shares
    one executor pool. The FAIR scheduler interleaves micro-batches across
    queries, so BR4/BR5/BR6 Hive tables all update live as expected.

Run:
    docker exec spark-master /opt/spark/bin/spark-submit \\
        --master spark://spark-master:7077 \\
        --conf spark.scheduler.mode=FAIR \\
        /opt/spark/apps/streaming/run_all_streams.py
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

_APPS_ROOT = Path(__file__).resolve().parent.parent
if str(_APPS_ROOT) not in sys.path:
    sys.path.insert(0, str(_APPS_ROOT))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from pipeline.pipeline_utils import get_spark, log_step  # noqa: E402
from streaming import br4_realtime_trip_monitoring as br4  # noqa: E402
from streaming import br5_dynamic_surge_pricing_trigger as br5  # noqa: E402
from streaming import br6_fleet_utilization as br6  # noqa: E402


KAFKA_BOOTSTRAP = "kafka:9092"
# Demo default: read topic from the beginning so BR4/5/6 still get data if the
# simulator already finished before streaming started. Override with
# KAFKA_STARTING_OFFSETS=latest for production-style "only new messages".
_KAFKA_STARTING = os.environ.get("KAFKA_STARTING_OFFSETS", "earliest")


def _kafka_json_stream(spark: SparkSession, topic: str, schema):
    """Read a Kafka topic and parse JSON values with the given schema."""
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", topic)
        .option("startingOffsets", _KAFKA_STARTING)
        .load()
    )
    return (
        raw.select(F.from_json(F.col("value").cast("string"), schema).alias("j"))
        .select("j.*")
    )


def start_br4(spark: SparkSession):
    log_step(f"[BR4] Reading Kafka: {br4.KAFKA_TOPIC}")
    raw = _kafka_json_stream(spark, br4.KAFKA_TOPIC, br4.TRIP_SCHEMA)
    wm = raw.withWatermark("pickup_datetime", br4.WATERMARK_DELAY)
    prepared = br4.prepare_stream_df(wm)
    partial = br4.build_trip_events(prepared)
    out = br4.add_event_id(partial)
    br4.ensure_hive_table(spark)
    log_step(f"[BR4] Streaming → {br4.OUTPUT_PATH}")
    return (
        out.writeStream.format("parquet")
        .queryName("br4_trip_event")
        .outputMode("append")
        .option("path", br4.OUTPUT_PATH)
        .option("checkpointLocation", br4.CHECKPOINT_PATH)
        .start()
    )


def start_br5(spark: SparkSession):
    log_step(f"[BR5] Reading Kafka: {br5.KAFKA_TOPIC}")
    raw = _kafka_json_stream(spark, br5.KAFKA_TOPIC, br5.EVENT_SCHEMA)
    events = br5.normalize_events(raw)
    surge_df = br5.compute_surge(events)
    br5.ensure_hive_table(spark)
    log_step(f"[BR5] Streaming → {br5.OUTPUT_PATH}")
    return (
        surge_df.writeStream.format("parquet")
        .queryName("br5_surge_zone")
        .outputMode("append")
        .option("path", br5.OUTPUT_PATH)
        .option("checkpointLocation", br5.CHECKPOINT_PATH)
        .start()
    )


def start_br6(spark: SparkSession):
    log_step(f"[BR6] Reading Kafka: {br6.KAFKA_TOPIC}")
    raw = _kafka_json_stream(spark, br6.KAFKA_TOPIC, br6.EVENT_SCHEMA)
    events = br6.normalize_events(raw)
    fleet_df = br6.compute_fleet_status(events)
    br6.ensure_hive_table(spark)
    log_step(f"[BR6] Streaming → {br6.OUTPUT_PATH}")
    return (
        fleet_df.writeStream.format("parquet")
        .queryName("br6_fleet_status")
        .outputMode("append")
        .option("path", br6.OUTPUT_PATH)
        .option("checkpointLocation", br6.CHECKPOINT_PATH)
        .start()
    )


def main() -> None:
    # FAIR scheduler lets 3 streaming queries share executors fairly instead of
    # FIFO-starving each other when one micro-batch is slow.
    spark = get_spark(
        "W5_AllStreams_BR4_BR5_BR6",
        extra_conf={"spark.scheduler.mode": "FAIR"},
    )

    q4 = start_br4(spark)
    q5 = start_br5(spark)
    q6 = start_br6(spark)

    log_step("All 3 streaming queries running. Ctrl+C to stop all.")
    log_step(f"  BR4 id={q4.id}  BR5 id={q5.id}  BR6 id={q6.id}")

    # awaitAnyTermination returns when ANY query stops (including on error).
    # After that we stop the rest so the driver exits cleanly.
    try:
        spark.streams.awaitAnyTermination()
    finally:
        for q in (q4, q5, q6):
            try:
                if q.isActive:
                    q.stop()
            except Exception as exc:  # noqa: BLE001
                log_step(f"  Failed to stop query {q.name}: {exc}")


if __name__ == "__main__":
    main()
