"""
BR2 (Batch) — Route Operational Efficiency & Service Analytics.

Reads cleaned bus waypoints (`bus_db.bus_waypoint_cleaned` or `/bus/cleaned`),
computes per-vehicle segment distances via Haversine between consecutive GPS
pings, aggregates daily operational metrics per route, and writes Parquet output
matching `ddl/create_tables.hql` table `bus_db.route_operations`.

Run:
    docker exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark/apps/batch/br2_zone_based_revenue.py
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
DB = "bus_db"
INPUT_TABLE = f"{DB}.bus_waypoint_cleaned"
FALLBACK_PATH = "hdfs://namenode:9000/bus/cleaned"

OUTPUT_PATH = "hdfs://namenode:9000/bus/batch/route_operations"
OUTPUT_TABLE = f"{DB}.route_operations"

EARTH_RADIUS_KM = 6371.0
MAX_VALID_SEGMENT_KM = 5.0


def _read_cleaned(spark) -> DataFrame:
    try:
        log_step(f"Reading cleaned waypoints from Hive: {INPUT_TABLE}")
        return spark.table(INPUT_TABLE)
    except Exception as exc:
        log_step(f"WARNING: Hive table read failed ({exc}); falling back to {FALLBACK_PATH}")
        return spark.read.parquet(FALLBACK_PATH)


def compute_route_operations(df: DataFrame) -> DataFrame:
    ping_ts = F.when(
        F.col("ping_timestamp").cast("string").rlike("^[0-9]+$"),
        F.timestamp_micros(F.col("ping_timestamp").cast("long")),
    ).otherwise(F.col("ping_timestamp").cast("timestamp"))

    base = (
        df.withColumn("ping_ts", ping_ts)
        .withColumn("period_date", F.date_format("ping_ts", "yyyy-MM-dd"))
        .filter(
            F.col("route_id").isNotNull()
            & F.col("route_no").isNotNull()
            & F.col("period_date").isNotNull()
        )
    )

    w = Window.partitionBy("vehicle", "period_date").orderBy("ping_timestamp")
    prev_lon = F.lag("longitude").over(w)
    prev_lat = F.lag("latitude").over(w)

    lat1 = F.radians(prev_lat)
    lat2 = F.radians(F.col("latitude"))
    dlat = lat2 - lat1
    dlon = F.radians(F.col("longitude") - prev_lon)

    a = (
        F.pow(F.sin(dlat / 2.0), 2)
        + F.cos(lat1) * F.cos(lat2) * F.pow(F.sin(dlon / 2.0), 2)
    )
    raw_seg_km = F.lit(2.0 * EARTH_RADIUS_KM) * F.asin(F.sqrt(F.least(F.lit(1.0), a)))
    seg_km = (
        F.when(
            prev_lat.isNotNull() & (raw_seg_km >= F.lit(0.0)) & (raw_seg_km <= F.lit(MAX_VALID_SEGMENT_KM)),
            raw_seg_km,
        )
        .otherwise(F.lit(0.0))
    )

    with_seg = base.withColumn("seg_km", seg_km)

    agg = with_seg.groupBy("route_id", "route_no", "period_date").agg(
        F.count(F.lit(1)).cast("int").alias("total_pings"),
        F.countDistinct("vehicle").cast("int").alias("active_buses"),
        F.countDistinct("driver").cast("int").alias("active_drivers"),
        F.round(F.avg("speed_kmh"), 2).cast("double").alias("avg_speed_kmh"),
        F.round(F.avg(F.coalesce(F.col("ignition"), F.lit(0))), 4).cast("double").alias("ignition_on_pct"),
        F.round(F.avg(F.coalesce(F.col("aircon"), F.lit(0))), 4).cast("double").alias("aircon_on_pct"),
        F.sum(
            F.when(
                (F.coalesce(F.col("door_up"), F.lit(0)) == 1)
                | (F.coalesce(F.col("door_down"), F.lit(0)) == 1),
                1,
            ).otherwise(0)
        )
        .cast("int")
        .alias("door_events"),
        F.round(F.sum("seg_km"), 2).cast("double").alias("total_distance_km"),
    )

    return agg.withColumn(
        "ops_id",
        F.xxhash64("route_id", "route_no", "period_date").cast("bigint"),
    ).select(
        "ops_id",
        F.col("route_id").cast("int"),
        F.col("route_no").cast("string"),
        "total_pings",
        "active_buses",
        "active_drivers",
        "avg_speed_kmh",
        "ignition_on_pct",
        "aircon_on_pct",
        "door_events",
        "total_distance_km",
        "period_date",
    )


def main() -> None:
    spark = get_spark("W3_BR2_BusRouteOperations")

    df_in = _read_cleaned(spark)
    log_step("Computing daily route operational metrics")
    df_out = compute_route_operations(df_in)

    print("  Preview (top 20 route-days by total_distance_km):")
    df_out.orderBy(F.desc("total_distance_km")).show(20, truncate=False)

    log_step(f"Writing analytics output to {OUTPUT_PATH}")
    write_parquet(df_out, OUTPUT_PATH, partition_by=["period_date"])

    log_step("Registering Hive table + refreshing partitions")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB}")
    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS {OUTPUT_TABLE} (
            ops_id            BIGINT,
            route_id          INT,
            route_no          STRING,
            total_pings       INT,
            active_buses      INT,
            active_drivers    INT,
            avg_speed_kmh     DOUBLE,
            ignition_on_pct   DOUBLE,
            aircon_on_pct     DOUBLE,
            door_events       INT,
            total_distance_km DOUBLE
        )
        PARTITIONED BY (period_date STRING)
        STORED AS PARQUET
        LOCATION '{OUTPUT_PATH}'
        TBLPROPERTIES ("parquet.compression"="SNAPPY")
        """
    )
    spark.sql(f"MSCK REPAIR TABLE {OUTPUT_TABLE}")

    print("[br2_zone_based_revenue] Done.")
    spark.stop()


if __name__ == "__main__":
    main()
