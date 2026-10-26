#!/usr/bin/env bash
# =============================================================================
# Week 2 - Task 8 (All Members)
# End-to-end integration test: ingest (02_ingest) → denorm → clean → validate → Hive query.
# Requires Parquet under /taxi/raw/trips/ and taxi_zone_lookup.csv under /taxi/raw/ (01_upload_raw_to_hdfs.sh).
#
# Usage (from project root):
#   bash apps/ingest/03_e2e_test.sh
# =============================================================================

set -euo pipefail

MASTER="spark://spark-master:7077"
SPARK="docker exec spark-master /opt/spark/bin/spark-submit --master $MASTER"
APPS="/opt/spark/apps"

echo "=============================================="
echo " Week 2 End-to-End Integration Test"
echo "=============================================="
date

echo ""
echo "[Step 1/6] Check cluster health..."
set +o pipefail
docker exec namenode hdfs dfs -ls /taxi/raw/trips 2>/dev/null | head -5
set -o pipefail
echo "  HDFS OK"
# Do not pipe spark-submit --version to head: pipefail + SIGPIPE exits the whole script.
docker exec spark-master /opt/spark/bin/spark-submit --version >/dev/null 2>&1
echo "  Spark OK"

echo ""
echo "[Step 2/6] Ingest raw Parquet → core Hive tables (Member A)..."
$SPARK "$APPS/ingest/02_ingest.py"
echo "  Ingest OK"

echo ""
echo "[Step 3/6] Denormalize for cleaning..."
$SPARK "$APPS/ingest/02b_denormalize.py"
echo "  Denormalize OK"

echo ""
echo "[Step 4/6] Data cleaning (Member B)..."
$SPARK "$APPS/batch/00_data_cleaning.py"
echo "  Cleaning OK"

echo ""
echo "[Step 5/6] Data validation (Member C)..."
$SPARK "$APPS/quality/data_validation.py"
echo "  Validation OK"

echo ""
echo "[Step 6/6] Smoke-test Hive query via Spark SQL..."
# Spark 4: spark-submit rejects '-' (stdin); use a small driver script.
docker exec spark-master /opt/spark/bin/spark-submit \
    --master "$MASTER" \
    --conf spark.driver.extraJavaOptions="-Dfile.encoding=UTF-8" \
    "$APPS/ingest/e2e_smoke_hive.py"

echo ""
echo "=============================================="
echo " All steps PASSED. Week 2 milestone complete."
echo "=============================================="
