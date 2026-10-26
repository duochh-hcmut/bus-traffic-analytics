#!/usr/bin/env bash
# =============================================================================
# clear_test_data.sh
#
# Xóa toàn bộ dữ liệu đã ghi bởi pipeline (ingest / staging / cleaned / dq / eda /
# batch / stream / checkpoints) để tránh duplicate khi chạy test nhiều lần.
#
#   • Xóa file trên HDFS (external table locations)
#   • DROP DATABASE taxi_db CASCADE (chỉ metadata; file đã rm ở trên)
#   • Gọi lại ddl/init_schema.sh (mkdir + CREATE tables + views)
#
# Usage (từ thư mục gốc repo):
#   bash ddl/clear_test_data.sh              # giữ /taxi/raw
#   bash ddl/clear_test_data.sh --wipe-raw   # xóa luôn raw → cần 01_upload lại
#
# Biến môi trường:
#   NAMENODE=namenode     HIVESERVER=hiveserver
# =============================================================================
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

WIPE_RAW=false
for arg in "$@"; do
  case "$arg" in
    --wipe-raw) WIPE_RAW=true ;;
    -h|--help)
      echo "Usage: bash ddl/clear_test_data.sh [--wipe-raw]"
      exit 0
      ;;
  esac
done

NAMENODE="${NAMENODE:-namenode}"
HIVESERVER="${HIVESERVER:-hiveserver}"
BEELINE='beeline -u jdbc:hive2://localhost:10000 --silent=true'

echo "============================================================"
echo " Clear taxi pipeline data (HDFS + Hive taxi_db)"
echo "============================================================"

PATHS=(
  /taxi/core/trip
  /taxi/core/fare
  /taxi/core/payment
  /taxi/core/taxi_zone
  /taxi/staging
  /taxi/cleaned
  /taxi/dq/summary
  /taxi/eda
  /taxi/batch/demand_heatmap
  /taxi/batch/zone_revenue
  /taxi/batch/route_stats
  /taxi/stream/trip_event
  /taxi/stream/surge_zone
  /taxi/stream/fleet_status
  /taxi/stream/br5_incoming
  /taxi/stream/br4_incoming
  /taxi/stream/br6_incoming
  /taxi/checkpoints/br4
  /taxi/checkpoints/br5
  /taxi/checkpoints/br6
)

echo ""
echo "[1/3] hdfs dfs -rm -r (pipeline paths)..."
for p in "${PATHS[@]}"; do
  docker exec "$NAMENODE" hdfs dfs -rm -r -f "$p" || true
done

if [[ "$WIPE_RAW" == true ]]; then
  echo "       (--wipe-raw) removing /taxi/raw ..."
  docker exec "$NAMENODE" hdfs dfs -rm -r -f /taxi/raw || true
fi

echo ""
echo "[2/3] DROP DATABASE IF EXISTS taxi_db CASCADE ..."
docker exec "$HIVESERVER" $BEELINE -e "DROP DATABASE IF EXISTS taxi_db CASCADE;"

echo ""
echo "[3/3] Recreate dirs + taxi_db (init_schema.sh)..."
bash ddl/init_schema.sh

echo ""
echo "============================================================"
echo " Done."
if [[ "$WIPE_RAW" == true ]]; then
  echo " Raw đã xóa — chạy: bash apps/ingest/01_upload_raw_to_hdfs.sh ./data/raw"
else
  echo " Raw giữ nguyên — có thể chạy lại ingest / E2E."
fi
echo "============================================================"
