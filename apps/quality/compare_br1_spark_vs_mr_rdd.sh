#!/usr/bin/env bash
# =============================================================================
# compare_br1_spark_vs_mr_rdd.sh — Wall-clock BR1 DataFrame vs RDD MapReduce-style
#
# Requires: docker compose up, data already ingested + cleaned (demand_heatmap
# can exist; MR variant writes to demand_heatmap_mr_rdd only).
#
# Usage (repo root):
#   bash apps/quality/compare_br1_spark_vs_mr_rdd.sh
# =============================================================================

set -euo pipefail

# Prevent Git Bash (MSYS2 on Windows) from converting container/HDFS POSIX paths
export MSYS_NO_PATHCONV=1
export MSYS2_ARG_CONV_EXCL="*"

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT"

SPARK_SUBMIT=(docker exec spark-master /opt/spark/bin/spark-submit --master "spark://spark-master:7077")

if ! docker info >/dev/null 2>&1; then
  echo "Docker is not available; start Docker Desktop and \`docker compose up\` first." >&2
  exit 1
fi

echo "NOTE: Each spark-submit is a new JVM, but HDFS/OS page cache still favors"
echo "      whichever job runs *second*. For a fair number, swap order or take"
echo "      the median of several runs (ignore the first cold run)."
echo ""

echo "── BR1 DataFrame (Catalyst groupBy) ─────────────────────────────"
t0=$(date +%s)
"${SPARK_SUBMIT[@]}" /opt/spark/apps/batch/br1_demand_heatmap.py
t1=$(date +%s)
echo "  wall_seconds=$((t1 - t0))"
echo ""

echo "── BR1 MapReduce-style (RDD reduceByKey shuffle) ─────────────────"
t0=$(date +%s)
"${SPARK_SUBMIT[@]}" /opt/spark/apps/batch/br1_demand_heatmap_mapreduce_rdd.py
t1=$(date +%s)
echo "  wall_seconds=$((t1 - t0))"
echo ""
echo "Compare the two wall_seconds lines above for your report."
echo "MR output: hdfs://namenode:9000/bus/batch/demand_heatmap_mr_rdd  Hive: bus_db.demand_heatmap_mr_rdd"
