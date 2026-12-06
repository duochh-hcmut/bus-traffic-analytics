"""
Denormalize bus_db.v_bus_waypoint_full into staging Parquet for cleaning.

Reads bus_db.v_bus_waypoint_full (join of bus_waypoint + vehicle_route),
filters rows whose vehicle resolves to a known route_id, adds year/month
partitions, converts event_timestamp back to BIGINT Unix microseconds (for
Hive 2 Parquet compatibility), and writes to hdfs://namenode:9000/bus/staging/.

Run:
    docker exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark/apps/ingest/02b_denormalize.py
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ── Constants ─────────────────────────────────────────────────────────────────
STAGING_PATH = "hdfs://namenode:9000/bus/staging"
FALLBACK_WAYPOINT_PATH = "hdfs://namenode:9000/bus/core/waypoint"
FALLBACK_ROUTE_PATH = "hdfs://namenode:9000/bus/core/vehicle_route"
DB = "bus_db"


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("W2_BusDenormalizeForCleaning")
        .enableHiveSupport()
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        print(f"[02b_denormalize] Reading from {DB}.v_bus_waypoint_full")
        df = spark.table(f"{DB}.v_bus_waypoint_full")
    except Exception as exc:
        print(f"[02b_denormalize] View read failed ({exc}); joining core Parquet directly")
        wp = spark.read.parquet(FALLBACK_WAYPOINT_PATH)
        vr = spark.read.parquet(FALLBACK_ROUTE_PATH)
        df = (
            wp.join(vr, on="vehicle", how="left")
            .withColumn("event_timestamp", F.timestamp_micros(F.col("ping_timestamp")))
        )

    # Keep only waypoints whose vehicle resolves to a known route
    df = df.filter(F.col("route_id").isNotNull() & F.col("route_no").isNotNull())

    staging_df = (
        df.withColumn("year", F.year("event_timestamp").cast("int"))
        .withColumn("month", F.month("event_timestamp").cast("int"))
        .withColumn("ping_timestamp", F.unix_micros(F.col("event_timestamp")).cast("bigint"))
        .select(
            F.col("waypoint_id").cast("bigint"),
            F.col("vehicle").cast("string"),
            F.col("route_id").cast("int"),
            F.col("route_no").cast("string"),
            F.col("driver").cast("string"),
            "ping_timestamp",
            F.col("longitude").cast("double"),
            F.col("latitude").cast("double"),
            F.col("speed").cast("double"),
            F.col("heading").cast("double"),
            F.col("ignition").cast("int"),
            F.col("aircon").cast("int"),
            F.col("working").cast("int"),
            F.col("door_up").cast("int"),
            F.col("door_down").cast("int"),
            "year",
            "month",
        )
    )

    print(f"[02b_denormalize] Writing to {STAGING_PATH}")
    (
        staging_df.write
        .mode("overwrite")
        .partitionBy("year", "month")
        .option("compression", "snappy")
        .parquet(STAGING_PATH)
    )

    count = spark.read.parquet(STAGING_PATH).count()
    print(f"[02b_denormalize] Done. Written {count:,} rows.")
    spark.stop()


if __name__ == "__main__":
    main()
