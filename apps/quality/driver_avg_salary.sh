#!/usr/bin/env bash
set -euo pipefail

# Week 2 - Member C
# Compute average driver income from cleaned trips
# Output table: taxi_db.driver_salary_avg
#
# Run:
#   bash apps/quality/driver_salary_avg.sh

SPARK_CONTAINER="spark-master"

echo "[driver_salary_avg] Starting..."

docker exec "${SPARK_CONTAINER}" /opt/spark/bin/spark-sql <<'SQL'
CREATE DATABASE IF NOT EXISTS taxi_db;

-- Drop old table if re-run
DROP TABLE IF EXISTS taxi_db.driver_salary_avg;

-- Assumption:
-- estimated_income = fare_amount + tip_amount + tolls_amount + improvement_surcharge - mta_tax
-- You can change formula if your team uses another business rule.
CREATE TABLE taxi_db.driver_salary_avg
USING PARQUET
PARTITIONED BY (year, month)
AS
SELECT
    CAST(vendor_id AS STRING) AS vendor_id,
    COUNT(*) AS trip_count,
    ROUND(AVG(
        COALESCE(fare_amount, 0.0)
      + COALESCE(tip_amount, 0.0)
      + COALESCE(tolls_amount, 0.0)
      + COALESCE(improvement_surcharge, 0.0)
      - COALESCE(mta_tax, 0.0)
    ), 2) AS avg_income_per_trip,
    ROUND(SUM(
        COALESCE(fare_amount, 0.0)
      + COALESCE(tip_amount, 0.0)
      + COALESCE(tolls_amount, 0.0)
      + COALESCE(improvement_surcharge, 0.0)
      - COALESCE(mta_tax, 0.0)
    ), 2) AS total_income,
    year,
    month
FROM taxi_db.trips_cleaned
WHERE
    vendor_id IS NOT NULL
GROUP BY vendor_id, year, month;

-- Quick preview
SELECT * 
FROM taxi_db.driver_salary_avg
ORDER BY year, month, vendor_id
LIMIT 30;
SQL

echo "[driver_salary_avg] Done."