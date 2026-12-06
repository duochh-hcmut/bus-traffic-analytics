"""
Ingest raw HCMC Bus GPS multi-line JSON arrays and vehicle_route_mapping.csv
from HDFS and write normalized Parquet core tables:

  bus_db.vehicle_route -> hdfs://namenode:9000/bus/core/vehicle_route/
  bus_db.bus_waypoint  -> hdfs://namenode:9000/bus/core/waypoint/  (partitioned by event_date)

Raw layout (from ./data/archive):
  - hdfs://namenode:9000/bus/raw/waypoints/*.json (multi-line JSON arrays)
  - hdfs://namenode:9000/bus/raw/mappings/vehicle_route_mapping.csv

Run:
    docker exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark/apps/ingest/02_ingest.py
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# ── Constants ─────────────────────────────────────────────────────────────────
RAW_WAYPOINTS_PATH = "hdfs://namenode:9000/bus/raw/waypoints"
MAPPING_CSV_PATH = "hdfs://namenode:9000/bus/raw/mappings/vehicle_route_mapping.csv"

WAYPOINT_PATH = "hdfs://namenode:9000/bus/core/waypoint"
VEHICLE_ROUTE_PATH = "hdfs://namenode:9000/bus/core/vehicle_route"

DB = "bus_db"

RAW_WAYPOINT_SCHEMA = StructType([
    StructField("msgType", StringType(), True),
    StructField(
        "msgBusWayPoint",
        StructType([
            StructField("vehicle", StringType(), True),
            StructField("driver", StringType(), True),
            StructField("speed", DoubleType(), True),
            StructField("datetime", LongType(), True),
            StructField("x", DoubleType(), True),
            StructField("y", DoubleType(), True),
            StructField("heading", DoubleType(), True),
            StructField("ignition", BooleanType(), True),
            StructField("aircon", BooleanType(), True),
            StructField("working", BooleanType(), True),
            StructField("door_up", BooleanType(), True),
            StructField("door_down", BooleanType(), True),
        ]),
        True,
    ),
])

MAPPING_SCHEMA = StructType([
    StructField("vehicle", StringType(), True),
    StructField("route_id", IntegerType(), True),
    StructField("route_no", StringType(), True),
])


def build_vehicle_route(spark: SparkSession) -> DataFrame | None:
    """
    bus_db.vehicle_route — clean 1:1 vehicle -> primary (route_id, route_no).

    vehicle_route_mapping.csv has 1,547 rows across 967 vehicles because some
    buses alternate outbound/inbound variants (e.g. 163D / 163V). Picking a
    deterministic primary route per vehicle prevents join fan-out downstream.
    """
    try:
        raw_map = (
            spark.read
            .option("header", "true")
            .schema(MAPPING_SCHEMA)
            .csv(MAPPING_CSV_PATH)
        )
        cleaned = (
            raw_map.select(
                F.trim(F.col("vehicle")).alias("vehicle"),
                F.col("route_id").cast("int").alias("route_id"),
                F.trim(F.col("route_no")).alias("route_no"),
            )
            .filter(
                F.col("vehicle").isNotNull()
                & (F.col("vehicle") != "")
                & F.col("route_id").isNotNull()
                & F.col("route_no").isNotNull()
            )
        )
        w = Window.partitionBy("vehicle").orderBy(F.col("route_id").asc(), F.col("route_no").asc())
        return (
            cleaned.withColumn("_rn", F.row_number().over(w))
            .filter(F.col("_rn") == 1)
            .drop("_rn")
        )
    except Exception as exc:
        print(f"  WARNING: Could not load vehicle_route_mapping CSV ({exc}). Skipped.")
        return None


def build_bus_waypoint(raw: DataFrame) -> DataFrame:
    """
    Flatten MsgType_BusWayPoint JSON objects into bus_db.bus_waypoint schema.
    Converts datetime (Unix seconds) -> ping_timestamp (BIGINT microseconds)
    and casts boolean flags to INT (0/1/NULL) for Hive 2 Parquet compatibility.
    """
    flat = (
        raw.filter(
            (F.col("msgType") == F.lit("MsgType_BusWayPoint"))
            & F.col("msgBusWayPoint").isNotNull()
        )
        .select(
            F.col("msgType").cast("string").alias("msg_type"),
            F.trim(F.col("msgBusWayPoint.vehicle")).alias("vehicle"),
            F.trim(F.col("msgBusWayPoint.driver")).alias("driver"),
            F.col("msgBusWayPoint.datetime").cast("bigint").alias("raw_dt_sec"),
            F.col("msgBusWayPoint.x").cast("double").alias("longitude"),
            F.col("msgBusWayPoint.y").cast("double").alias("latitude"),
            F.col("msgBusWayPoint.speed").cast("double").alias("speed"),
            F.col("msgBusWayPoint.heading").cast("double").alias("heading"),
            F.col("msgBusWayPoint.ignition").cast("int").alias("ignition"),
            F.col("msgBusWayPoint.aircon").cast("int").alias("aircon"),
            F.col("msgBusWayPoint.working").cast("int").alias("working"),
            F.col("msgBusWayPoint.door_up").cast("int").alias("door_up"),
            F.col("msgBusWayPoint.door_down").cast("int").alias("door_down"),
        )
        .filter(
            F.col("vehicle").isNotNull()
            & (F.col("vehicle") != "")
            & F.col("raw_dt_sec").isNotNull()
            & F.col("longitude").isNotNull()
            & F.col("latitude").isNotNull()
        )
    )

    return flat.select(
        F.monotonically_increasing_id().cast("bigint").alias("waypoint_id"),
        "msg_type",
        "vehicle",
        "driver",
        (F.col("raw_dt_sec") * F.lit(1_000_000)).cast("bigint").alias("ping_timestamp"),
        "longitude",
        "latitude",
        "speed",
        "heading",
        "ignition",
        "aircon",
        "working",
        "door_up",
        "door_down",
        F.date_format(F.timestamp_seconds(F.col("raw_dt_sec")), "yyyy-MM-dd").alias("event_date"),
    )


def write_parquet(df: DataFrame, path: str, partition_by: list[str] | None = None) -> None:
    writer = df.write.mode("overwrite").option("compression", "snappy")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.parquet(path)


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("W2_A_BusIngest")
        .enableHiveSupport()
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # ── 1. vehicle_route dimension ────────────────────────────────────────────
    print(f"[ingest] Writing vehicle_route from {MAPPING_CSV_PATH}...")
    routes_df = build_vehicle_route(spark)
    if routes_df is not None:
        write_parquet(routes_df, VEHICLE_ROUTE_PATH)
        print(f"  Unique vehicles mapped: {routes_df.count():,}")

    # ── 2. Read multi-line JSON arrays from HDFS ──────────────────────────────
    print(f"\n[ingest] Reading multi-line JSON waypoints: {RAW_WAYPOINTS_PATH}")
    raw = (
        spark.read
        .option("multiLine", "true")
        .schema(RAW_WAYPOINT_SCHEMA)
        .json(RAW_WAYPOINTS_PATH)
    )

    waypoint_df = build_bus_waypoint(raw)
    print(f"\n[ingest] Writing bus_waypoint to {WAYPOINT_PATH} (partitioned by event_date)...")
    write_parquet(waypoint_df, WAYPOINT_PATH, partition_by=["event_date"])

    # ── 3. Register Hive partitions ───────────────────────────────────────────
    print("\n[ingest] Refreshing Hive partitions...")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB}")
    spark.sql(f"MSCK REPAIR TABLE {DB}.bus_waypoint")
    total = spark.table(f"{DB}.bus_waypoint").count()
    print(f"  bus_waypoint rows registered: {total:,}")

    print("\n[ingest] All done.")
    spark.stop()


if __name__ == "__main__":
    main()
