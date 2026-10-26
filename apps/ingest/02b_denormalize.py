"""
Week 2 - ETL Pipeline (Member A/B)
Denormalize v_trip_full into staging Parquet for data cleaning.

Reads taxi_db.v_trip_full (join of trip + fare + payment + taxi_zone),
maps columns to cleaning schema, and writes to /taxi/staging/.

Schema mapping:
  pickup_zone_id  -> pickup_zone
  dropoff_zone_id -> dropoff_zone
  base_fare       -> fare_amount
  + year, month from pickup_datetime

Run:
    docker exec spark-master spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark/apps/ingest/02b_denormalize.py
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ── Constants ─────────────────────────────────────────────────────────────────
STAGING_PATH = "hdfs://namenode:9000/taxi/staging"
DB = "taxi_db"


def main():
    spark = (
        SparkSession.builder
        .appName("W2_DenormalizeForCleaning")
        .enableHiveSupport()
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print(f"[02b_denormalize] Reading from {DB}.v_trip_full")
    df = spark.table(f"{DB}.v_trip_full")

    # ETL rule: keep only trips whose pickup/dropoff zones resolve to a known borough.
    # This prevents downstream marts (e.g. BR1) from producing NULL/Unknown borough buckets.
    df = df.filter(F.col("pickup_borough").isNotNull() & F.col("dropoff_borough").isNotNull())

    # Map columns for cleaning schema + add year, month
    staging_df = (
        df
        .withColumn("year", F.year("pickup_datetime"))
        .withColumn("month", F.month("pickup_datetime"))
        .withColumnRenamed("pickup_zone_id", "pickup_zone")
        .withColumnRenamed("dropoff_zone_id", "dropoff_zone")
        .withColumnRenamed("base_fare", "fare_amount")
    )

    count = staging_df.count()
    print(f"  Records: {count:,}")

    print(f"[02b_denormalize] Writing to {STAGING_PATH}")
    (
        staging_df.write
        .mode("overwrite")
        .partitionBy("year", "month")
        .option("compression", "snappy")
        .parquet(STAGING_PATH)
    )

    print(f"[02b_denormalize] Done. Written {count:,} rows.")
    spark.stop()


if __name__ == "__main__":
    main()
