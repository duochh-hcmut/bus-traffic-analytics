"""
BR1 alternative — MapReduce-style aggregation on Spark (RDD shuffle).

Same business outcome as `br1_demand_heatmap.py` (route x date x hour ping
density), expressed using RDD reduceByKey over ((route_id, route_no, period_date,
hour_slot), (ping_count, vehicle_set/distinct)) — here we deduplicate (route,
date, hour, vehicle) or aggregate pings + unique vehicles via RDD reduceByKey
without DataFrame groupBy.

Output is written to `hdfs://namenode:9000/bus/batch/demand_heatmap_mr_rdd`
and registered as `bus_db.demand_heatmap_mr_rdd`.

Run:
    docker exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark/apps/batch/br1_demand_heatmap_mapreduce_rdd.py
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

_APPS_ROOT = Path(__file__).resolve().parent.parent
_BATCH_DIR = Path(__file__).resolve().parent
for _p in (_APPS_ROOT, _BATCH_DIR):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import br1_demand_heatmap as br1  # noqa: E402
from pipeline.pipeline_utils import get_spark, log_step, write_parquet  # noqa: E402

DB_NAME = br1.DB_NAME
OUTPUT_PATH = "hdfs://namenode:9000/bus/batch/demand_heatmap_mr_rdd"
OUTPUT_TABLE = f"{DB_NAME}.demand_heatmap_mr_rdd"


def _refresh_hive_table(spark) -> None:
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB_NAME}")
    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS {OUTPUT_TABLE} (
            heatmap_id     BIGINT,
            route_id       INT,
            route_no       STRING,
            hour_slot      INT,
            ping_count     INT,
            unique_buses   INT,
            demand_density DOUBLE
        )
        PARTITIONED BY (period_date STRING)
        STORED AS PARQUET
        LOCATION '{OUTPUT_PATH}'
        TBLPROPERTIES ("parquet.compression"="SNAPPY")
        """
    )
    spark.sql(f"MSCK REPAIR TABLE {OUTPUT_TABLE}")


def _merge_bucket(a: tuple[int, set[str]], b: tuple[int, set[str]]) -> tuple[int, set[str]]:
    return (a[0] + b[0], a[1] | b[1])


def main() -> None:
    t0 = time.perf_counter()
    spark = get_spark("W3_B_BR1_BusDemandHeatmap_MR_RDD")

    df_raw = br1._read_waypoints(spark)  # pylint: disable=protected-access
    log_step("Normalizing waypoints (same rules as DataFrame BR1)")
    df_wp = br1.normalize_waypoint_columns(df_raw)

    log_step("MapReduce-style: map -> reduceByKey (pings + unique vehicles)")
    projected = (
        df_wp.select(
            F.col("route_id").cast("int"),
            F.col("route_no").cast("string"),
            F.date_format("ping_ts", "yyyy-MM-dd").alias("period_date"),
            F.hour("ping_ts").cast("int").alias("hour_slot"),
            F.col("vehicle").cast("string"),
        )
        .filter(F.col("hour_slot").between(0, 23))
    )

    # First aggregate per (route_id, route_no, period_date, hour_slot, vehicle)
    # so sets stay small during reduceByKey.
    veh_rdd = (
        projected.rdd
        .map(lambda r: ((int(r[0]), str(r[1]), str(r[2]), int(r[3]), str(r[4])), 1))
        .reduceByKey(lambda x, y: x + y)
    )

    counts_rdd = (
        veh_rdd.map(lambda kv: ((kv[0][0], kv[0][1], kv[0][2], kv[0][3]), (kv[1], 1)))
        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
    )

    log_step("Materialize shuffle result as DataFrame")
    row_rdd = counts_rdd.map(
        lambda kv: (kv[0][0], kv[0][1], kv[0][2], kv[0][3], kv[1][0], kv[1][1])
    )
    schema = StructType([
        StructField("route_id", IntegerType(), False),
        StructField("route_no", StringType(), False),
        StructField("period_date", StringType(), False),
        StructField("hour_slot", IntegerType(), False),
        StructField("ping_count", IntegerType(), False),
        StructField("unique_buses", IntegerType(), False),
    ])
    df_counts = spark.createDataFrame(row_rdd, schema=schema)

    log_step("Computing demand_density (DataFrame Window, same as BR1)")
    df_out = br1.add_demand_density(df_counts)

    log_step(f"Writing Parquet: {OUTPUT_PATH}")
    write_parquet(df_out, OUTPUT_PATH, partition_by=["period_date"])

    log_step("Hive external table (MR benchmark output)")
    _refresh_hive_table(spark)

    log_step("Preview")
    df_out.orderBy(F.col("period_date").desc(), F.col("ping_count").desc()).show(10, truncate=False)

    wall = time.perf_counter() - t0
    print(f"[br1_demand_heatmap_mapreduce_rdd] Done. wall_seconds={wall:.2f}")
    spark.stop()


if __name__ == "__main__":
    main()
