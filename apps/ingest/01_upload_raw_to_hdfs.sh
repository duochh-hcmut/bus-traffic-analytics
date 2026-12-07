#!/usr/bin/env bash
# =============================================================================
# apps/ingest/01_upload_raw_to_hdfs.sh
# Upload raw HCMC Bus GPS JSON telemetry and CSV vehicle mappings to HDFS.
#
# Usage (from project root on the host):
#   bash apps/ingest/01_upload_raw_to_hdfs.sh [LOCAL_DATA_DIR] [--sample-only]
#
# LOCAL_DATA_DIR defaults to ./data/archive
#   --sample-only : upload only sample.json + vehicle_route_mapping.csv (~71 MB)
#                   instead of all part1/*.json + part2/*.json (~34 GB)
#
# Expected source structure:
#   ./data/archive/sample.json
#   ./data/archive/vehicle_route_mapping.csv
#   ./data/archive/part1/*.json
#   ./data/archive/part2/*.json
# =============================================================================

set -euo pipefail

# Prevent Git Bash (MSYS2 on Windows) from converting container/HDFS POSIX paths
export MSYS_NO_PATHCONV=1
export MSYS2_ARG_CONV_EXCL="*"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$REPO_ROOT"

_host_path() {
    if command -v cygpath >/dev/null 2>&1; then
        cygpath -m "$1"
    else
        printf '%s\n' "$1"
    fi
}

LOCAL_DIR="./data/archive"
SAMPLE_ONLY=false

for arg in "$@"; do
    case "$arg" in
        --sample-only) SAMPLE_ONLY=true ;;
        -h|--help) sed -n '2,18p' "$0"; exit 0 ;;
        *) LOCAL_DIR="$arg" ;;
    esac
done

NAMENODE_CONTAINER="${NAMENODE:-namenode}"

echo "=== [Ingest] Upload raw HCMC Bus telemetry (JSON & CSV) to HDFS ==="
echo "Local source  : $LOCAL_DIR"
echo "Sample only   : $SAMPLE_ONLY"
echo "HDFS container: $NAMENODE_CONTAINER"
echo ""

# ── 1. Create HDFS directory layout ──────────────────────────────────────────
echo "[1/4] Creating HDFS directory structure..."
docker exec "$NAMENODE_CONTAINER" hdfs dfs -mkdir -p \
    /bus/raw \
    /bus/raw/waypoints \
    /bus/raw/mappings \
    /bus/core/waypoint \
    /bus/core/vehicle_route \
    /bus/staging \
    /bus/cleaned \
    /bus/batch/demand_heatmap \
    /bus/batch/demand_heatmap_mr_rdd \
    /bus/batch/route_operations \
    /bus/batch/route_stats \
    /bus/stream/bus_event \
    /bus/stream/route_headway \
    /bus/stream/fleet_status \
    /bus/stream/br4_incoming \
    /bus/stream/br5_incoming \
    /bus/stream/br6_incoming \
    /bus/checkpoints/br4 \
    /bus/checkpoints/br5 \
    /bus/checkpoints/br6 \
    /bus/dq/summary \
    /bus/eda \
    /bus/streaming_input \
    /user/hive/warehouse

echo "    Waiting for HDFS to leave safe mode (needed before chmod)..."
for _i in $(seq 1 60); do
    if docker exec "$NAMENODE_CONTAINER" hdfs dfsadmin -safemode get 2>/dev/null | grep -qi 'Safe mode is OFF'; then
        break
    fi
    sleep 2
done

docker exec "$NAMENODE_CONTAINER" hdfs dfs -chmod -R 777 /bus /user/hive/warehouse
echo "    Done."

# ── 2. Upload Bus GPS JSON Files ─────────────────────────────────────────────
echo "[2/4] Uploading Bus GPS JSON files to /bus/raw/waypoints/..."
JSON_COUNT=0

if [[ "$SAMPLE_ONLY" == true ]]; then
    SAMPLE_FILE="$LOCAL_DIR/sample.json"
    if [ -f "$SAMPLE_FILE" ]; then
        docker cp "$(_host_path "$SAMPLE_FILE")" "$NAMENODE_CONTAINER":/tmp/sample.json
        docker exec "$NAMENODE_CONTAINER" hdfs dfs -put -f /tmp/sample.json /bus/raw/waypoints/sample.json
        docker exec "$NAMENODE_CONTAINER" rm -f /tmp/sample.json
        JSON_COUNT=1
        echo "    Uploaded sample.json."
    else
        echo "    WARNING: $SAMPLE_FILE not found."
    fi
else
    while IFS= read -r -d '' f; do
        FNAME=$(basename "$f")
        PARENT_DIR=$(basename "$(dirname "$f")")
        if [[ "$PARENT_DIR" == "part1" || "$PARENT_DIR" == "part2" ]]; then
            TARGET_HDFS_PATH="/bus/raw/waypoints/${PARENT_DIR}_${FNAME}"
        else
            TARGET_HDFS_PATH="/bus/raw/waypoints/${FNAME}"
        fi

        docker cp "$(_host_path "$f")" "$NAMENODE_CONTAINER":/tmp/"$FNAME"
        docker exec "$NAMENODE_CONTAINER" hdfs dfs -put -f /tmp/"$FNAME" "$TARGET_HDFS_PATH"
        docker exec "$NAMENODE_CONTAINER" rm -f /tmp/"$FNAME"

        JSON_COUNT=$((JSON_COUNT + 1))
        if (( JSON_COUNT % 20 == 0 )); then
            echo "    Uploaded $JSON_COUNT JSON file(s)..."
        fi
    done < <(find "$LOCAL_DIR" -type f -name "*.json" -print0)
fi

echo "    Total uploaded: $JSON_COUNT JSON file(s)."

# ── 3. Upload Vehicle Route Mapping CSV ──────────────────────────────────────
echo "[3/4] Uploading vehicle route mapping file..."
MAPPING_FILE="$LOCAL_DIR/vehicle_route_mapping.csv"

if [ -f "$MAPPING_FILE" ]; then
    docker cp "$(_host_path "$MAPPING_FILE")" "$NAMENODE_CONTAINER":/tmp/vehicle_route_mapping.csv
    docker exec "$NAMENODE_CONTAINER" hdfs dfs -put -f /tmp/vehicle_route_mapping.csv /bus/raw/mappings/vehicle_route_mapping.csv
    docker exec "$NAMENODE_CONTAINER" rm -f /tmp/vehicle_route_mapping.csv
    echo "    Done."
else
    echo "    WARNING: $MAPPING_FILE not found. Vehicle route mapping upload skipped."
fi

# ── 4. Verify ────────────────────────────────────────────────────────────────
echo "[4/4] Verifying HDFS contents..."
echo "--- /bus/raw/waypoints (JSON arrays sample) ---"
docker exec "$NAMENODE_CONTAINER" hdfs dfs -ls /bus/raw/waypoints 2>/dev/null | head -n 15 || true
echo "--- /bus/raw/mappings (CSV lookups) ---"
docker exec "$NAMENODE_CONTAINER" hdfs dfs -ls /bus/raw/mappings || true

echo ""
echo "=== Upload complete. Next step: run bash ddl/init_schema.sh ==="
