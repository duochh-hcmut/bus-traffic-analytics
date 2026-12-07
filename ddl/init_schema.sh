#!/usr/bin/env bash
# =============================================================================
# ddl/init_schema.sh
# One-shot script to bootstrap bus_db in the Hive metastore for the HCMC Bus
# GPS telemetry dataset in ./data/archive.
#
# Steps:
#   1. Create HDFS directory tree
#   2. Copy DDL files into hiveserver container
#   3. Create bus_db database
#   4. Execute create_tables.hql
#   5. Execute create_views.hql
#   6. Print SHOW TABLES to confirm
#
# Usage (from project root):
#   bash ddl/init_schema.sh
# =============================================================================

set -euo pipefail

# Prevent Git Bash (MSYS2 on Windows) from converting container/HDFS POSIX paths
export MSYS_NO_PATHCONV=1
export MSYS2_ARG_CONV_EXCL="*"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

NAMENODE="${NAMENODE:-namenode}"
HIVESERVER="${HIVESERVER:-hiveserver}"
BEELINE="beeline -u jdbc:hive2://localhost:10000 --silent=true"
DDL_DIR="/opt/ddl"   # mount point inside hiveserver container

echo "============================================================"
echo " bus_db Schema Initializer"
echo "============================================================"

# ── 1. Create HDFS directories ────────────────────────────────────────────────
echo ""
echo "[1/5] Creating HDFS directory tree..."
docker exec "$NAMENODE" hdfs dfs -mkdir -p \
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

echo "  Waiting for HDFS to leave safe mode (needed before chmod)..."
for _i in $(seq 1 60); do
    if docker exec "$NAMENODE" hdfs dfsadmin -safemode get 2>/dev/null | grep -qi 'Safe mode is OFF'; then
        break
    fi
    sleep 2
done

docker exec "$NAMENODE" hdfs dfs -chmod -R 777 /bus /user/hive/warehouse
echo "  Done."

# ── 2. Copy DDL files into hiveserver container ───────────────────────────────
echo ""
echo "[2/5] Copying DDL files into hiveserver..."
docker exec "$HIVESERVER" mkdir -p "$DDL_DIR"
docker cp ddl/create_tables.hql "$HIVESERVER":"$DDL_DIR"/create_tables.hql
docker cp ddl/create_views.hql  "$HIVESERVER":"$DDL_DIR"/create_views.hql
echo "  Done."

# ── 3. Create database ─────────────────────────────────────────────────────────
echo ""
echo "[3/5] Creating bus_db database..."
docker exec "$HIVESERVER" $BEELINE \
    -e "CREATE DATABASE IF NOT EXISTS bus_db COMMENT 'HCMC Bus GPS Telemetry & Traffic Analytics';"
echo "  Done."

# ── 4. Create tables ───────────────────────────────────────────────────────────
echo ""
echo "[4/5] Creating tables (create_tables.hql)..."
docker exec "$HIVESERVER" $BEELINE \
    -f "$DDL_DIR/create_tables.hql"
echo "  Done."

# ── 5. Create views ────────────────────────────────────────────────────────────
echo ""
echo "[5/5] Creating views (create_views.hql)..."
docker exec "$HIVESERVER" $BEELINE \
    -f "$DDL_DIR/create_views.hql"
echo "  Done."

# ── Verify ─────────────────────────────────────────────────────────────────────
echo ""
echo "============================================================"
echo " Tables and Views in bus_db:"
echo "============================================================"
docker exec "$HIVESERVER" $BEELINE \
    -e "USE bus_db; SHOW TABLES;"

echo ""
echo "============================================================"
echo " Schema initialization complete."
echo " Next step: upload ./data/archive to HDFS (/bus/raw/...)"
echo "============================================================"
