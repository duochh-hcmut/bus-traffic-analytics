"""
BR1 alternative — MapReduce-style aggregation on Spark (RDD shuffle).

Same business outcome as `br1_demand_heatmap.py` (zone × date × hour demand),
but the heavy aggregation is expressed as:

  map:    each bucket → (composite_key, trip_count)
  reduce: reduceByKey(sum)  (shuffle + reduce, like MapReduce combiner/reducer)

Aggregation is done only via RDD **reduceByKey** (shuffle), not via
`aggregate_demand()` / DataFrame `groupBy` — otherwise you would measure
Spark twice and any wall-clock “win” for MR would mostly be noise / cache effects.

After the shuffle, density + borough + Hive registration reuse the DataFrame
helpers from the canonical BR1 job for identical mart schema.

Run (same as other batch jobs):
    docker exec spark-master /opt/spark/bin/spark-submit \\
        --master spark://spark-master:7077 \\
        /opt/spark/apps/batch/br1_demand_heatmap_mapreduce_rdd.py

Output is written to a *separate* HDFS path / Hive table so it does not
overwrite `demand_heatmap` used by the web demo.
"""

# pylint: disable=import-error

from __future__ import annotations

import operator
import sys
import time
from pathlib import Path

from pyspark.sql import functions as F

_APPS_ROOT = Path(__file__).resolve().parent.parent
_BATCH_DIR = Path(__file__).resolve().parent
for _p in (_APPS_ROOT, _BATCH_DIR):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import br1_demand_heatmap as br1  # noqa: E402

from pipeline.pipeline_utils import get_spark, log_step, write_parquet  # noqa: E402

DB_NAME = br1.DB_NAME
OUTPUT_PATH = "hdfs://namenode:9000/taxi/batch/demand_heatmap_mr_rdd"
OUTPUT_TABLE = f"{DB_NAME}.demand_heatmap_mr_rdd"


def _refresh_hive_table(spark) -> None:
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB_NAME}")
    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS {OUTPUT_TABLE} (
            heatmap_id BIGINT,
            zone_id INT,
            hour_slot INT,
            trip_count INT,
            demand_density FLOAT,
            borough STRING
        )
        PARTITIONED BY (period_date DATE)
        STORED AS PARQUET
        LOCATION '{OUTPUT_PATH}'
        """
    )
    spark.sql(f"MSCK REPAIR TABLE {OUTPUT_TABLE}")


def main() -> None:
    t0 = time.perf_counter()
    spark = get_spark("W3_B_BR1_DemandHeatmap_MR_RDD")

    df_trips_raw = br1._read_trips(spark)  # pylint: disable=protected-access
    df_zone = br1._read_zones(spark)  # pylint: disable=protected-access

    log_step("Normalize trips (same rules as DataFrame BR1)")
    df_trips = br1.normalize_trip_columns(df_trips_raw)

    log_step("MapReduce-style: map → reduceByKey(sum) only (no DataFrame groupBy)")
    if br1._has_cols(  # pylint: disable=protected-access
        df_trips,
        ["zone_id", "borough", "period_date", "hour_slot", "trip_count"],
    ):
        pair_rdd = (
            df_trips.select(
                F.col("zone_id").cast("int"),
                F.col("period_date").cast("string"),
                F.col("hour_slot").cast("int"),
                F.col("trip_count").cast("int"),
            )
            .rdd.map(lambda r: ((r[0], r[1], r[2]), int(r[3])))
        )
    else:
        projected = (
            df_trips.select(
                F.col("zone_id").cast("int"),
                F.to_date("pickup_ts").alias("period_date"),
                F.hour("pickup_ts").cast("int").alias("hour_slot"),
            )
            .filter(F.col("hour_slot").between(0, 23))
        )
        pair_rdd = projected.rdd.map(
            lambda r: ((r[0], str(r[1]), int(r[2])), 1)
        )

    counts_rdd = pair_rdd.reduceByKey(operator.add)

    log_step("Materialize shuffle result as DataFrame")
    row_rdd = counts_rdd.map(
        lambda kv: (kv[0][0], kv[0][1], kv[0][2], kv[1])
    )
    df_counts = spark.createDataFrame(
        row_rdd,
        schema=["zone_id", "period_date", "hour_slot", "trip_count"],
    ).withColumn("period_date", F.to_date("period_date"))

    log_step("Demand density + borough (DataFrame ops, same as BR1)")
    df_den = br1.add_demand_density(df_counts)
    df_out = br1.enrich_borough(df_den, df_zone)

    log_step(f"Writing Parquet: {OUTPUT_PATH}")
    write_parquet(df_out, OUTPUT_PATH, partition_by=["period_date"])

    log_step("Hive external table (MR benchmark output)")
    _refresh_hive_table(spark)

    log_step("Preview")
    df_out.orderBy(F.col("period_date").desc(), F.col("trip_count").desc()).show(10, truncate=False)

    wall = time.perf_counter() - t0
    print(f"[br1_demand_heatmap_mapreduce_rdd] Done. wall_seconds={wall:.2f}")
    spark.stop()


if __name__ == "__main__":
    main()
