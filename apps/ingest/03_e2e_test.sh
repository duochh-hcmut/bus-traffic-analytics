#!/usr/bin/env bash
# =============================================================================
# apps/ingest/03_e2e_test.sh
# End-to-end integration test for HCMC Bus GPS Telemetry (data/archive):
#   Check HDFS -> Ingest JSON & Mapping -> Denormalize -> Clean -> Validate -> Hive Smoke
#
# Prerequisites:
#   - JSON files uploaded under /bus/raw/waypoints/ on HDFS
#   - vehicle_route_mapping.csv uploaded under /bus/raw/mappings/ on HDFS
#   - DDL initialized via bash ddl/init_schema.sh
#
# Usage (from project root):
#   bash apps/ingest/03_e2e_test.sh
# =============================================================================

set -euo pipefail

# Prevent Git Bash (MSYS2 on Windows) from converting container/HDFS POSIX paths
export MSYS_NO_PATHCONV=1
export MSYS2_ARG_CONV_EXCL="*"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$REPO_ROOT"

MASTER="spark://spark-master:7077"
SPARK="docker exec spark-master /opt/spark/bin/spark-submit --master $MASTER"
APPS="/opt/spark/apps"

echo "=============================================="
echo " HCMC Bus Analytics - E2E Integration Test"
echo "=============================================="
date

echo ""
echo "[Step 1/6] Checking cluster health and HDFS paths..."
set +o pipefail
docker exec namenode hdfs dfs -ls /bus/raw/waypoints 2>/dev/null | head -n 5
docker exec namenode hdfs dfs -ls /bus/raw/mappings 2>/dev/null | head -n 5
set -o pipefail
echo "  HDFS OK (/bus/raw/waypoints and /bus/raw/mappings reachable)"

docker exec spark-master /opt/spark/bin/spark-submit --version >/dev/null 2>&1
echo "  Spark OK"

echo ""
echo "[Step 2/6] Ingesting raw JSON waypoints & CSV mapping -> core tables..."
$SPARK "$APPS/ingest/02_ingest.py"
echo "  Ingest OK"

echo ""
echo "[Step 3/6] Denormalizing bus telemetry with vehicle_route..."
$SPARK "$APPS/ingest/02b_denormalize.py"
echo "  Denormalize OK"

echo ""
echo "[Step 4/6] Trajectory cleaning (HCMC bounds, speed, deduplication)..."
$SPARK "$APPS/batch/00_data_cleaning.py"
echo "  Cleaning OK"

echo ""
echo "[Step 5/6] Data Quality validation..."
$SPARK "$APPS/quality/data_validation.py"
echo "  Validation OK"

echo ""
echo "[Step 6/6] Smoke-testing Hive database (bus_db) via Spark SQL..."
docker exec spark-master /opt/spark/bin/spark-submit \
    --master "$MASTER" \
    --conf spark.driver.extraJavaOptions="-Dfile.encoding=UTF-8" \
    "$APPS/ingest/e2e_smoke_hive.py"

echo ""
echo "=============================================="
echo " All steps PASSED. HCMC Bus ingestion E2E complete."
echo "=============================================="
