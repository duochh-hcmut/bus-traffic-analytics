#!/usr/bin/env bash
# =============================================================================
# run_batch.sh — Infrastructure + HCMC Bus batch pipeline (no streaming)
# Compatible with Git Bash (Windows MSYS2) and macOS/Linux Bash (3.2+).
#
# Stages:
#   1. Docker Compose up (HDFS, Hive, Spark, Kafka, web-demo)
#   2. Upload raw data from ./data/archive to HDFS
#   3. Initialize Hive schema (bus_db DDL + views)
#   4. Ingest raw JSON/CSV -> core tables (vehicle_route, bus_waypoint)
#   5. Denormalize -> staging
#   6. Data cleaning -> cleaned layer (bus_waypoint_cleaned)
#   7. Batch BR1 (DataFrame mart + RDD MapReduce-style)
#   8. Batch BR2 (Route Operations)
#   9. Batch BR3 (Route Stats)
#
# Usage:
#   bash run_batch.sh                 # full batch pipeline (all files in data/archive)
#   bash run_batch.sh --sample-only   # fast demo using sample.json only
#   bash run_batch.sh --from 5        # resume from step 5
# =============================================================================

set -euo pipefail

# Prevent Git Bash (MSYS2 on Windows) from converting container/HDFS POSIX paths
export MSYS_NO_PATHCONV=1
export MSYS2_ARG_CONV_EXCL="*"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$REPO_ROOT"

FROM_STEP=1
UPLOAD_ARGS=()

while [[ $# -gt 0 ]]; do
    case "$1" in
        --from) FROM_STEP="$2"; shift 2 ;;
        --sample-only) UPLOAD_ARGS+=("--sample-only"); shift ;;
        -h|--help) sed -n '2,23p' "$0"; exit 0 ;;
        *) echo "Unknown option: $1"; exit 1 ;;
    esac
done

SPARK_SUBMIT="docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077"

run_step() {
    local step_num="$1"
    local step_name="$2"
    shift 2
    if (( step_num < FROM_STEP )); then
        echo "⏭  Step $step_num: $step_name (skipped — --from $FROM_STEP)"
        return
    fi
    echo ""
    echo "════════════════════════════════════════════════════════════"
    echo "  Step $step_num: $step_name"
    echo "════════════════════════════════════════════════════════════"
    "$@"
    echo "  ✓ Step $step_num complete."
}

run_br1() {
    echo "── BR1 DataFrame -> bus_db.demand_heatmap (web demo) ──"
    $SPARK_SUBMIT /opt/spark/apps/batch/br1_demand_heatmap.py
    echo "── BR1 RDD reduceByKey -> bus_db.demand_heatmap_mr_rdd (benchmark) ──"
    $SPARK_SUBMIT /opt/spark/apps/batch/br1_demand_heatmap_mapreduce_rdd.py
}

run_step 1 "Docker Compose up (infra only, NOT simulator)" \
    docker compose up -d --build \
        namenode datanode \
        hive-metastore-db hive-metastore-init hive-metastore hiveserver \
        spark-master spark-worker \
        kafka kafka-ui \
        web-demo

if (( FROM_STEP <= 1 )); then
    echo "  Waiting 30s for services to stabilize..."
    sleep 30
fi

run_step 2 "Upload raw data (./data/archive) to HDFS" \
    bash apps/ingest/01_upload_raw_to_hdfs.sh ./data/archive ${UPLOAD_ARGS[@]+"${UPLOAD_ARGS[@]}"}

run_step 3 "Initialize Hive schema (bus_db DDL + views)" \
    bash ddl/init_schema.sh

run_step 4 "Ingest: raw JSON/CSV -> core tables" \
    $SPARK_SUBMIT /opt/spark/apps/ingest/02_ingest.py

run_step 5 "Denormalize: v_bus_waypoint_full -> staging Parquet" \
    $SPARK_SUBMIT /opt/spark/apps/ingest/02b_denormalize.py

run_step 6 "Data cleaning: staging -> cleaned" \
    $SPARK_SUBMIT /opt/spark/apps/batch/00_data_cleaning.py

run_step 7 "Batch BR1: Route Ping Heatmap (DataFrame + RDD MapReduce-style)" \
    run_br1

run_step 8 "Batch BR2: Route Operations" \
    $SPARK_SUBMIT /opt/spark/apps/batch/br2_zone_based_revenue.py

run_step 9 "Batch BR3: Route Stats" \
    $SPARK_SUBMIT /opt/spark/apps/batch/br3_route_optimization_data_preparation.py

echo ""
echo "════════════════════════════════════════════════════════════"
echo "  Batch pipeline complete."
echo ""
echo "  Web demo (BR1/BR2/BR3 ready): http://localhost:8501"
echo "  Spark Master:                 http://localhost:8080"
echo "  HDFS NameNode:                http://localhost:9870"
echo "  Kafka UI:                     http://localhost:8081"
echo ""
echo "  Next — start streaming for BR4/BR5/BR6:"
echo "    bash run_stream.sh all        # recommended: 1 driver, 3 queries"
echo "    bash run_stream.sh br4        # single stream (isolated driver)"
echo "════════════════════════════════════════════════════════════"
