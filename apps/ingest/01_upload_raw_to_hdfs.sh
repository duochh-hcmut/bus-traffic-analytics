#!/usr/bin/env bash
# =============================================================================
# Week 2 - Task 1 (Member A)
# Upload raw NYC Yellow Taxi CSV files to HDFS.
#
# Usage (from project root on the host):
#   bash apps/ingest/01_upload_raw_to_hdfs.sh [LOCAL_DATA_DIR]
#
# LOCAL_DATA_DIR defaults to ./data/raw
#
# Expected CSV naming convention:
#   yellow_tripdata_YYYY-MM.csv
#   taxi_zone_lookup.csv        (zone reference)
# =============================================================================

set -euo pipefail

LOCAL_DIR="${1:-./data/raw}"
NAMENODE_CONTAINER="namenode"

echo "=== [Member A] Upload raw data to HDFS ==="
echo "Local source  : $LOCAL_DIR"
echo "HDFS container: $NAMENODE_CONTAINER"
echo ""

# ── 1. Create HDFS directory layout ──────────────────────────────────────────
echo "[1/4] Creating HDFS directory structure..."
docker exec "$NAMENODE_CONTAINER" hdfs dfs -mkdir -p \
    /taxi/raw \
    /taxi/raw/trips \
    /taxi/core/taxi_zone \
    /taxi/core/trip \
    /taxi/core/fare \
    /taxi/core/payment \
    /taxi/staging \
    /taxi/cleaned \
    /taxi/batch/demand_heatmap \
    /taxi/batch/demand_heatmap_mr_rdd \
    /taxi/batch/zone_revenue \
    /taxi/batch/route_stats \
    /taxi/stream/trip_event \
    /taxi/stream/surge_zone \
    /taxi/stream/fleet_status \
    /taxi/stream/br5_incoming \
    /taxi/stream/br4_incoming \
    /taxi/stream/br6_incoming \
    /taxi/checkpoints/br4 \
    /taxi/checkpoints/br5 \
    /taxi/checkpoints/br6 \
    /taxi/dq/summary \
    /taxi/eda \
    /user/hive/warehouse

# chmod is rejected while the Namenode is in safe mode (common right after compose up).
echo "   Waiting for HDFS to leave safe mode (needed before chmod)..."
for _i in $(seq 1 60); do
    if docker exec "$NAMENODE_CONTAINER" hdfs dfsadmin -safemode get 2>/dev/null | grep -qi 'Safe mode is OFF'; then
        break
    fi
    sleep 2
done

docker exec "$NAMENODE_CONTAINER" hdfs dfs -chmod -R 777 /taxi /user/hive/warehouse
echo "   Done."

# ── 2. Upload Yellow Taxi CSVs ────────────────────────────────────────────────
echo "[2/4] Uploading yellow taxi CSV files..."
YELLOW_COUNT=0
for f in "$LOCAL_DIR"/yellow_tripdata_*.parquet; do
    [ -f "$f" ] || { echo "   No yellow_tripdata_*.parquet files found in $LOCAL_DIR. Skipping."; break; }
    FNAME=$(basename "$f")
    echo "   -> $FNAME"
    docker cp "$f" "$NAMENODE_CONTAINER":/tmp/"$FNAME"
    docker exec "$NAMENODE_CONTAINER" hdfs dfs -put -f /tmp/"$FNAME" /taxi/raw/trips/"$FNAME"
    docker exec "$NAMENODE_CONTAINER" rm /tmp/"$FNAME"
    YELLOW_COUNT=$((YELLOW_COUNT + 1))
done
echo "   Uploaded $YELLOW_COUNT file(s)."

# ── 3. Upload Zone Reference CSV ─────────────────────────────────────────────
echo "[3/4] Uploading zone reference file..."
ZONE_FILE="$LOCAL_DIR/taxi_zone_lookup.csv"
if [ -f "$ZONE_FILE" ]; then
    docker cp "$ZONE_FILE" "$NAMENODE_CONTAINER":/tmp/taxi_zone_lookup.csv
    docker exec "$NAMENODE_CONTAINER" hdfs dfs -put -f /tmp/taxi_zone_lookup.csv /taxi/raw/taxi_zone_lookup.csv
    docker exec "$NAMENODE_CONTAINER" rm /tmp/taxi_zone_lookup.csv
    echo "   Done."
else
    echo "   WARNING: $ZONE_FILE not found. Zone reference upload skipped."
fi

# ── 4. Verify ─────────────────────────────────────────────────────────────────
echo "[4/4] Verifying HDFS contents..."
echo "--- /taxi/raw (CSV) ---"
docker exec "$NAMENODE_CONTAINER" hdfs dfs -ls /taxi/raw || true
echo "--- /taxi/raw/trips (Parquet) ---"
docker exec "$NAMENODE_CONTAINER" hdfs dfs -ls /taxi/raw/trips || true
echo "--- /taxi/core/taxi_zone ---"
docker exec "$NAMENODE_CONTAINER" hdfs dfs -ls /taxi/core/taxi_zone || true

echo ""
echo "=== Upload complete. Next step: run bash ddl/init_schema.sh ==="
