#!/usr/bin/env bash
# =============================================================================
# run_batch.sh — Infrastructure + batch pipeline (no streaming)
#
# Stages:
#   1. Docker Compose up (HDFS, Hive, Spark, Kafka, web-demo)
#   2. Upload raw Parquet to HDFS
#   3. Initialize Hive schema (DDL + views)
#   4. Ingest raw → core tables (trip, fare, payment, taxi_zone)
#   5. Denormalize → staging
#   6. Data cleaning → cleaned layer
#   7. Batch BRs (BR1 DataFrame + BR1 RDD MR-style, BR2, BR3)
#
# After this script, the web demo at http://localhost:8501 can show BR1/BR2/BR3
# (batch pages) immediately. Streaming (BR4/BR5/BR6) is started separately via
# `run_stream.sh`.
#
# Usage:
#   bash run_batch.sh              # full batch pipeline
#   bash run_batch.sh --from 5     # resume from step 5
# =============================================================================

set -euo pipefail

FROM_STEP=1

while [[ $# -gt 0 ]]; do
    case "$1" in
        --from) FROM_STEP="$2"; shift 2 ;;
        -h|--help) sed -n '2,20p' "$0"; exit 0 ;;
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

run_step 1 "Docker Compose up (infra only, NOT simulator)" \
    docker compose up -d --build \
        namenode datanode \
        hive-metastore-db hive-metastore-init hive-metastore hiveserver \
        spark-master spark-worker \
        kafka kafka-ui \
        web-demo

echo "  Waiting 30s for services to stabilize..."
sleep 30

run_step 2 "Upload raw data to HDFS" \
    bash apps/ingest/01_upload_raw_to_hdfs.sh

run_step 3 "Initialize Hive schema (DDL + views)" \
    bash ddl/init_schema.sh

run_step 4 "Ingest: raw Parquet → core tables" \
    $SPARK_SUBMIT /opt/spark/apps/ingest/02_ingest.py

run_step 5 "Denormalize: v_trip_full → staging Parquet" \
    $SPARK_SUBMIT /opt/spark/apps/ingest/02b_denormalize.py

run_step 6 "Data cleaning: staging → cleaned" \
    $SPARK_SUBMIT /opt/spark/apps/batch/00_data_cleaning.py

run_step 7 "Batch BR1: Demand Heatmap (DataFrame mart + RDD MapReduce-style for report)" \
    bash -c 'set -euo pipefail
      echo "── BR1 DataFrame → taxi_db.demand_heatmap (web demo) ──"
      docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
        /opt/spark/apps/batch/br1_demand_heatmap.py
      echo "── BR1 RDD reduceByKey → taxi_db.demand_heatmap_mr_rdd (benchmark) ──"
      docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
        /opt/spark/apps/batch/br1_demand_heatmap_mapreduce_rdd.py'

run_step 7 "Batch BR2: Zone Revenue" \
    $SPARK_SUBMIT /opt/spark/apps/batch/br2_zone_based_revenue.py

run_step 7 "Batch BR3: Route Stats" \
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
