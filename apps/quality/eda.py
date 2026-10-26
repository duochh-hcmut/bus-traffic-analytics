"""
Week 2 - Task 6 (Member C)
Exploratory Data Analysis (EDA) on the cleaned Yellow Taxi dataset.

Analyses:
  1. Record count summary (total / by year-month)
  2. Numeric column statistics (mean, stddev, min, p25, p50, p75, max)
  3. Trip distance distribution buckets
  4. Fare amount distribution buckets
  5. Demand by hour of day
  6. Demand by day of week
  7. Top 10 busiest pickup zones
  8. Top 10 busiest dropoff zones
  9. Passenger count distribution
  10. Payment type distribution
  11. Correlation: distance vs. fare

All outputs are printed as ASCII tables via DataFrame.show().
Parquet summaries are written to hdfs://namenode:9000/taxi/eda/ for later use.

Run:
    docker exec spark-master /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        /opt/spark/apps/quality/eda.py
"""

import sys
from pathlib import Path

_APPS_ROOT = Path(__file__).resolve().parent.parent
if str(_APPS_ROOT) not in sys.path:
    sys.path.insert(0, str(_APPS_ROOT))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pipeline.pipeline_utils import get_spark, log_step, write_parquet

# ── Config ────────────────────────────────────────────────────────────────────
CLEANED_PATH = "hdfs://namenode:9000/taxi/cleaned"
EDA_OUT      = "hdfs://namenode:9000/taxi/eda"


def section(title: str) -> None:
    print(f"\n{'─'*60}")
    print(f"  {title}")
    print('─'*60)


def main():
    spark = get_spark("W2_C_EDA")

    log_step("Loading cleaned dataset...")
    df = spark.read.parquet(CLEANED_PATH)
    # Stored as BIGINT µs for Hive; convert for time-of-day / dow analytics.
    df = (
        df.withColumn("pickup_datetime", F.timestamp_micros(F.col("pickup_datetime")))
        .withColumn("dropoff_datetime", F.timestamp_micros(F.col("dropoff_datetime")))
    )
    df.cache()
    total = df.count()
    print(f"  Total rows: {total:,}")

    # ── 1. Record count by year-month ─────────────────────────────────────────
    section("1. Record count by Year-Month")
    monthly = (
        df.groupBy("year", "month")
        .agg(F.count("*").alias("trip_count"))
        .orderBy("year", "month")
    )
    monthly.show(36, truncate=False)
    write_parquet(monthly, f"{EDA_OUT}/monthly_counts")

    # ── 2. Numeric statistics ─────────────────────────────────────────────────
    section("2. Numeric Column Statistics")
    numeric_cols = ["trip_distance", "fare_amount", "tip_amount",
                    "total_amount", "passenger_count", "trip_duration_min"]
    df.select(numeric_cols).summary(
        "count", "mean", "stddev", "min", "25%", "50%", "75%", "max"
    ).show(truncate=False)

    # ── 3. Trip distance distribution ────────────────────────────────────────
    section("3. Trip Distance Distribution (miles)")
    dist_buckets = df.select(
        F.when(F.col("trip_distance") < 1,   "< 1 mi")
         .when(F.col("trip_distance") < 3,   "1–3 mi")
         .when(F.col("trip_distance") < 5,   "3–5 mi")
         .when(F.col("trip_distance") < 10,  "5–10 mi")
         .when(F.col("trip_distance") < 20,  "10–20 mi")
         .otherwise(">= 20 mi")
         .alias("distance_bucket")
    ).groupBy("distance_bucket").count().orderBy("distance_bucket")
    dist_buckets.show(truncate=False)
    write_parquet(dist_buckets, f"{EDA_OUT}/distance_distribution")

    # ── 4. Fare amount distribution ───────────────────────────────────────────
    section("4. Fare Amount Distribution (USD)")
    fare_buckets = df.select(
        F.when(F.col("fare_amount") < 5,    "< $5")
         .when(F.col("fare_amount") < 10,   "$5–10")
         .when(F.col("fare_amount") < 20,   "$10–20")
         .when(F.col("fare_amount") < 50,   "$20–50")
         .when(F.col("fare_amount") < 100,  "$50–100")
         .otherwise(">= $100")
         .alias("fare_bucket")
    ).groupBy("fare_bucket").count().orderBy("fare_bucket")
    fare_buckets.show(truncate=False)
    write_parquet(fare_buckets, f"{EDA_OUT}/fare_distribution")

    # ── 5. Demand by hour of day ──────────────────────────────────────────────
    section("5. Trip Demand by Hour of Day")
    hourly = (
        df.withColumn("hour", F.hour("pickup_datetime"))
        .groupBy("hour")
        .agg(
            F.count("*").alias("trip_count"),
            F.round(F.mean("fare_amount"), 2).alias("avg_fare"),
        )
        .orderBy("hour")
    )
    hourly.show(24, truncate=False)
    write_parquet(hourly, f"{EDA_OUT}/hourly_demand")

    # ── 6. Demand by day of week ─────────────────────────────────────────────
    section("6. Trip Demand by Day of Week (1=Sun, 7=Sat)")
    dow_labels = {1: "Sun", 2: "Mon", 3: "Tue", 4: "Wed",
                  5: "Thu", 6: "Fri", 7: "Sat"}
    dow_map = F.create_map(
        *[item for pair in [(F.lit(k), F.lit(v)) for k, v in dow_labels.items()]
          for item in pair]
    )
    daily = (
        df.withColumn("dow", F.dayofweek("pickup_datetime"))
        .withColumn("day_name", dow_map[F.col("dow")])
        .groupBy("dow", "day_name")
        .agg(F.count("*").alias("trip_count"))
        .orderBy("dow")
    )
    daily.show(truncate=False)
    write_parquet(daily, f"{EDA_OUT}/dow_demand")

    # ── 7. Top 10 busiest pickup zones ────────────────────────────────────────
    section("7. Top 10 Busiest Pickup Zones")
    top_pickup = (
        df.groupBy("pickup_zone")
        .agg(
            F.count("*").alias("trip_count"),
            F.round(F.mean("fare_amount"), 2).alias("avg_fare"),
        )
        .orderBy(F.desc("trip_count"))
        .limit(10)
    )
    top_pickup.show(truncate=False)
    write_parquet(top_pickup, f"{EDA_OUT}/top_pickup_zones")

    # ── 8. Top 10 busiest dropoff zones ──────────────────────────────────────
    section("8. Top 10 Busiest Dropoff Zones")
    top_dropoff = (
        df.groupBy("dropoff_zone")
        .agg(F.count("*").alias("trip_count"))
        .orderBy(F.desc("trip_count"))
        .limit(10)
    )
    top_dropoff.show(truncate=False)
    write_parquet(top_dropoff, f"{EDA_OUT}/top_dropoff_zones")

    # ── 9. Passenger count distribution ──────────────────────────────────────
    section("9. Passenger Count Distribution")
    pax = (
        df.groupBy("passenger_count")
        .count()
        .orderBy("passenger_count")
    )
    pax.show(truncate=False)

    # ── 10. Payment type distribution ────────────────────────────────────────
    section("10. Payment Type Distribution")
    # 1=Credit card, 2=Cash, 3=No charge, 4=Dispute, 5=Unknown, 6=Voided
    payment_labels = F.create_map(
        F.lit(1), F.lit("Credit card"),
        F.lit(2), F.lit("Cash"),
        F.lit(3), F.lit("No charge"),
        F.lit(4), F.lit("Dispute"),
        F.lit(5), F.lit("Unknown"),
        F.lit(6), F.lit("Voided"),
    )
    payment = (
        df.withColumn("payment_label", payment_labels[F.col("payment_type")])
        .groupBy("payment_type", "payment_label")
        .count()
        .orderBy("payment_type")
    )
    payment.show(truncate=False)

    # ── 11. Correlation: distance vs fare ────────────────────────────────────
    section("11. Pearson Correlation: trip_distance ↔ fare_amount")
    corr_val = df.stat.corr("trip_distance", "fare_amount")
    print(f"  Correlation: {corr_val:.4f}")

    section("EDA Complete")
    print(f"  EDA summaries saved to {EDA_OUT}/")

    df.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
