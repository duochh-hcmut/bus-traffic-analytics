"""
Week 2 - Task 4 (Member A)
Ingest raw Yellow Taxi Parquet files from HDFS and write three normalized tables:

  taxi_db.trip      → hdfs://namenode:9000/taxi/core/trip/      (partitioned by pickup_date)
  taxi_db.fare      → hdfs://namenode:9000/taxi/core/fare/
  taxi_db.payment   → hdfs://namenode:9000/taxi/core/payment/
  taxi_db.taxi_zone → hdfs://namenode:9000/taxi/core/taxi_zone/  (from zone CSV)

Raw layout: Parquet under hdfs://namenode:9000/taxi/raw/trips/ (CSV zone file not in this folder).

Actual source file columns (yellow_tripdata_2025-01.parquet):
  VendorID, tpep_pickup_datetime, tpep_dropoff_datetime, passenger_count,
  trip_distance, RatecodeID, store_and_fwd_flag, PULocationID, DOLocationID,
  payment_type, fare_amount, extra, mta_tax, tip_amount, tolls_amount,
  improvement_surcharge, total_amount, congestion_surcharge,
  Airport_fee (capital A!), cbd_congestion_fee

Run:
    docker exec spark-master spark-submit \\
        --master spark://spark-master:7077 \\
        /opt/spark/apps/ingest/02_ingest.py
"""

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

# ── Constants ─────────────────────────────────────────────────────────────────
RAW_PATH       = "hdfs://namenode:9000/taxi/raw/trips"
ZONE_CSV_PATH  = "hdfs://namenode:9000/taxi/raw/taxi_zone_lookup.csv"

TRIP_PATH      = "hdfs://namenode:9000/taxi/core/trip"
FARE_PATH      = "hdfs://namenode:9000/taxi/core/fare"
PAYMENT_PATH   = "hdfs://namenode:9000/taxi/core/payment"
TAXI_ZONE_PATH = "hdfs://namenode:9000/taxi/core/taxi_zone"

DB = "taxi_db"

ZONE_SCHEMA = StructType([
    StructField("LocationID",   IntegerType(), True),
    StructField("Borough",      StringType(),  True),
    StructField("Zone",         StringType(),  True),
    StructField("service_zone", StringType(),  True),
])


def normalize_raw(raw: DataFrame) -> DataFrame:
    """
    Fix column inconsistencies in the raw Parquet before splitting:
      - Rename 'Airport_fee' (capital A) → 'airport_fee' (lowercase)
      - Assign a single trip_id shared by all three output tables
    """
    return (
        raw
        .withColumnRenamed("Airport_fee", "airport_fee")
        .withColumn("trip_id", F.monotonically_increasing_id())
    )


def build_trip(raw: DataFrame) -> DataFrame:
    """taxi_db.trip — partitioned by pickup_date (YYYY-MM-DD)."""
    return raw.select(
        F.col("trip_id").cast("bigint"),
        F.col("VendorID").cast("int").alias("vendor_id"),
        F.col("tpep_pickup_datetime").alias("pickup_datetime"),
        F.col("tpep_dropoff_datetime").alias("dropoff_datetime"),
        F.col("PULocationID").cast("int").alias("pickup_zone_id"),
        F.col("DOLocationID").cast("int").alias("dropoff_zone_id"),
        F.col("passenger_count").cast("int"),
        F.col("trip_distance").cast("double"),
        F.col("RatecodeID").cast("int").alias("rate_code_id"),
        F.col("store_and_fwd_flag").cast("string"),
        # Partition key derived from timestamp (already TIMESTAMP in Parquet)
        F.date_format("tpep_pickup_datetime", "yyyy-MM-dd").alias("pickup_date"),
    )


def build_fare(raw: DataFrame) -> DataFrame:
    """taxi_db.fare — 1:1 with trip via trip_id. DOUBLE in Parquet for Hive 2 compatibility."""
    return raw.select(
        F.col("trip_id").cast("bigint").alias("fare_id"),   # same value as trip_id (1:1)
        F.col("trip_id").cast("bigint"),
        F.col("fare_amount").cast("double").alias("base_fare"),
        F.col("extra").cast("double").alias("extra_charges"),
        F.col("mta_tax").cast("double"),
        F.col("improvement_surcharge").cast("double"),
        F.col("congestion_surcharge").cast("double"),
        F.col("airport_fee").cast("double"),
        F.coalesce(F.col("cbd_congestion_fee"), F.lit(0.0)).cast("double").alias("cbd_congestion_fee"),
    )


def build_payment(raw: DataFrame) -> DataFrame:
    """taxi_db.payment — 1:1 with trip via trip_id. DOUBLE for Hive 2 Parquet reads."""
    return raw.select(
        F.col("trip_id").cast("bigint").alias("payment_id"),  # same value as trip_id (1:1)
        F.col("trip_id").cast("bigint"),
        F.col("payment_type").cast("int"),
        F.col("tip_amount").cast("double"),
        F.col("tolls_amount").cast("double"),
        F.col("total_amount").cast("double"),
    )


def build_taxi_zone(spark: SparkSession) -> DataFrame | None:
    """taxi_db.taxi_zone — from taxi_zone_lookup.csv."""
    try:
        raw_zones = (
            spark.read
            .option("header", "true")
            .schema(ZONE_SCHEMA)
            .csv(ZONE_CSV_PATH)
        )
        # Transform/clean dimension data at ingest (ETL): avoid propagating invalid borough
        # values into downstream marts (BR1..BR6).
        invalid_boroughs = {"N/A", "Unknown"}

        zones = (
            raw_zones.select(
                F.col("LocationID").cast("int").alias("zone_id"),
                F.trim(F.col("Borough").cast("string")).alias("borough"),
                F.trim(F.col("Zone").cast("string")).alias("zone_name"),
                F.trim(F.col("service_zone").cast("string")).alias("service_zone"),
            )
            .filter(F.col("zone_id").isNotNull() & (F.col("zone_id") > F.lit(0)))
            .filter(F.col("borough").isNotNull())
            .filter(~F.col("borough").isin(list(invalid_boroughs)))
        )
        return zones
    except Exception as e:
        print(f"  WARNING: Could not load zone CSV ({e}). taxi_zone skipped.")
        return None


def write_parquet(df: DataFrame, path: str, partition_by: list = None):
    writer = df.write.mode("overwrite").option("compression", "snappy")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.parquet(path)


def main():
    spark = (
        SparkSession.builder
        .appName("W2_A_Ingest")
        .enableHiveSupport()
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # ── 1. Read raw Parquet (schema inferred automatically) ───────────────────
    print(f"[ingest] Reading: {RAW_PATH}")
    raw = spark.read.parquet(RAW_PATH)  # directory: /taxi/raw/trips (CSV stays in /taxi/raw/)
    raw = normalize_raw(raw)
    # Do not cache() before count(): storage + shuffle peaks RAM and triggers OOM (exit 137)
    # on small Docker workers. One count + three writes re-scans Parquet from HDFS (acceptable here).
    total = raw.count()
    print(f"  Raw records : {total:,}")
    print(f"  Columns     : {raw.columns}")

    # ── 2. taxi_zone (independent of raw) ────────────────────────────────────
    print("\n[ingest] Writing taxi_zone...")
    zones_df = build_taxi_zone(spark)
    if zones_df is not None:
        write_parquet(zones_df, TAXI_ZONE_PATH)
        print(f"  Zones written: {zones_df.count()}")

    # ── 3. trip ───────────────────────────────────────────────────────────────
    print("\n[ingest] Writing trip...")
    trip_df = build_trip(raw)
    write_parquet(trip_df, TRIP_PATH, partition_by=["pickup_date"])
    print(f"  Trip rows written: {total:,}")

    # ── 4. fare ───────────────────────────────────────────────────────────────
    print("\n[ingest] Writing fare...")
    fare_df = build_fare(raw)
    write_parquet(fare_df, FARE_PATH)
    print(f"  Fare rows written: {total:,}")

    # ── 5. payment ────────────────────────────────────────────────────────────
    print("\n[ingest] Writing payment...")
    payment_df = build_payment(raw)
    write_parquet(payment_df, PAYMENT_PATH)
    print(f"  Payment rows written: {total:,}")

    # ── 6. Register Hive partitions ───────────────────────────────────────────
    print("\n[ingest] Refreshing Hive partitions...")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB}")
    spark.sql(f"MSCK REPAIR TABLE {DB}.trip")
    print("  Done.")

    print("\n[ingest] All done.")
    spark.stop()


if __name__ == "__main__":
    main()
