"""
Week 3 - BR2 (aligned to schema)
Zone-based revenue analytics (batch).

Reads daily zone revenue metrics from the canonical Hive view `taxi_db.v_zone_daily_revenue`
and writes Parquet output matching `ddl/create_tables.hql` table `taxi_db.zone_revenue`.

Run:
    docker exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark/apps/batch/br2_zone_based_revenue.py
"""

# pylint: disable=import-error

import sys
from pathlib import Path

# spark-submit only adds the script dir to sys.path — `pipeline` lives under apps/
_APPS_ROOT = Path(__file__).resolve().parent.parent
if str(_APPS_ROOT) not in sys.path:
    sys.path.insert(0, str(_APPS_ROOT))

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pipeline.pipeline_utils import get_spark, log_step, write_parquet

# ── Constants ─────────────────────────────────────────────────────────────────
DB = "taxi_db"
INPUT_VIEW = f"{DB}.v_zone_daily_revenue"

OUTPUT_PATH = "hdfs://namenode:9000/taxi/batch/zone_revenue"
OUTPUT_TABLE = f"{DB}.zone_revenue"


def ensure_columns(df: DataFrame) -> None:
    required = [
        "zone_id",
        "period_date",
        "total_trips",
        "total_revenue",
        "avg_fare",
        "avg_tip_rate",
        "avg_distance_km",
        "revenue_per_km",
    ]
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise ValueError(f"Missing required columns in {INPUT_VIEW}: {missing}")


def to_zone_revenue_schema(df: DataFrame) -> DataFrame:
    """
    Align output to `ddl/create_tables.hql` table taxi_db.zone_revenue.

    DDL expects:
      - revenue_id BIGINT
      - zone_id INT
      - total_revenue DECIMAL(12,2)
      - total_trips INT
      - avg_fare DECIMAL(8,2)
      - avg_tip_rate DOUBLE
      - avg_distance_km DOUBLE
      - revenue_per_km DOUBLE
    Partitioned by:
      - period_date STRING (YYYY-MM-DD)
    """
    df1 = (
        df.select(
            F.col("zone_id").cast("int").alias("zone_id"),
            F.col("period_date").cast("string").alias("period_date"),
            F.col("total_revenue").cast("double").alias("total_revenue"),
            F.col("total_trips").cast("int").alias("total_trips"),
            F.col("avg_fare").cast("double").alias("avg_fare"),
            F.col("avg_tip_rate").cast("double").alias("avg_tip_rate"),
            F.col("avg_distance_km").cast("double").alias("avg_distance_km"),
            F.col("revenue_per_km").cast("double").alias("revenue_per_km"),
        )
        .filter(F.col("zone_id").isNotNull() & F.col("period_date").isNotNull())
    )

    # Deterministic surrogate key (stable across reruns)
    df2 = df1.withColumn(
        "revenue_id",
        F.xxhash64("zone_id", "period_date").cast("bigint"),
    )

    # Cast to DECIMAL where required by DDL (avoid floating drift)
    return df2.select(
        "revenue_id",
        "zone_id",
        F.round(F.col("total_revenue"), 2).cast("decimal(12,2)").alias("total_revenue"),
        "total_trips",
        F.round(F.col("avg_fare"), 2).cast("decimal(8,2)").alias("avg_fare"),
        "avg_tip_rate",
        "avg_distance_km",
        "revenue_per_km",
        "period_date",
    )


def main() -> None:
    spark = get_spark("W3_BR2_ZoneRevenue")

    log_step(f"Reading canonical view: {INPUT_VIEW}")
    df_in = spark.table(INPUT_VIEW)
    print(f"  Input rows: {df_in.count():,}")

    log_step("Validating input schema")
    ensure_columns(df_in)

    log_step("Conforming to taxi_db.zone_revenue schema")
    df_out = to_zone_revenue_schema(df_in)

    print("  Preview (top 20 zone-days by total_revenue):")
    df_out.orderBy(F.desc("total_revenue")).show(20, truncate=False)

    log_step(f"Writing analytics output to {OUTPUT_PATH}")
    write_parquet(df_out, OUTPUT_PATH, partition_by=["period_date"])

    log_step("Registering Hive table + refreshing partitions")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB}")
    spark.sql(
        f"""
        CREATE EXTERNAL TABLE IF NOT EXISTS {OUTPUT_TABLE} (
            revenue_id BIGINT,
            zone_id INT,
            total_revenue DECIMAL(12,2),
            total_trips INT,
            avg_fare DECIMAL(8,2),
            avg_tip_rate DOUBLE,
            avg_distance_km DOUBLE,
            revenue_per_km DOUBLE
        )
        PARTITIONED BY (period_date STRING)
        STORED AS PARQUET
        LOCATION '{OUTPUT_PATH}'
        """
    )
    spark.sql(f"MSCK REPAIR TABLE {OUTPUT_TABLE}")

    print("[br2_zone_based_revenue] Done.")
    spark.stop()


if __name__ == "__main__":
    main()

