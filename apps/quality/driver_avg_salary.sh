#!/usr/bin/env bash
set -euo pipefail

# Prevent Git Bash (MSYS2 on Windows) from converting container/HDFS POSIX paths
export MSYS_NO_PATHCONV=1
export MSYS2_ARG_CONV_EXCL="*"

# Compute per-driver operational telemetry summary from cleaned bus waypoints
# Output table: bus_db.driver_activity_summary
#
# Run:
#   bash apps/quality/driver_avg_salary.sh

SPARK_CONTAINER="${SPARK_MASTER:-spark-master}"

echo "[driver_activity_summary] Starting..."

docker exec "${SPARK_CONTAINER}" /opt/spark/bin/spark-sql <<'SQL'
CREATE DATABASE IF NOT EXISTS bus_db;

DROP TABLE IF EXISTS bus_db.driver_activity_summary;

CREATE TABLE bus_db.driver_activity_summary
USING PARQUET
PARTITIONED BY (year, month)
AS
SELECT
    driver,
    COUNT(*) AS total_pings,
    COUNT(DISTINCT vehicle) AS vehicles_driven,
    COUNT(DISTINCT route_no) AS routes_served,
    ROUND(AVG(speed_kmh), 2) AS avg_speed_kmh,
    SUM(COALESCE(door_up, 0) + COALESCE(door_down, 0)) AS total_door_events,
    year,
    month
FROM bus_db.bus_waypoint_cleaned
WHERE
    driver IS NOT NULL AND driver != ''
GROUP BY driver, year, month;

SELECT *
FROM bus_db.driver_activity_summary
ORDER BY year, month, total_pings DESC
LIMIT 30;
SQL

echo "[driver_activity_summary] Done."
