#!/usr/bin/env bash
# =============================================================================
# ddl/init_schema.sh
# One-shot script to bootstrap taxi_db in the Hive metastore.
#
# Steps:
#   1. Create HDFS directory tree
#   2. Create taxi_db database
#   3. Execute create_tables.hql
#   4. Execute create_views.hql
#   5. Print SHOW TABLES to confirm
#
# Usage (from project root):
#   bash ddl/init_schema.sh
# =============================================================================

set -euo pipefail

NAMENODE="namenode"
HIVESERVER="hiveserver"
BEELINE="beeline -u jdbc:hive2://localhost:10000 --silent=true"
DDL_DIR="/opt/ddl"   # mount point inside hiveserver container

echo "============================================================"
echo " taxi_db Schema Initializer"
echo "============================================================"

# ── 1. Create HDFS directories ────────────────────────────────────────────────
echo ""
echo "[1/5] Creating HDFS directory tree..."
docker exec "$NAMENODE" hdfs dfs -mkdir -p \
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
    /user/hive/warehouse \
    /taxi/streaming_input

echo "  Waiting for HDFS to leave safe mode (needed before chmod)..."
for _i in $(seq 1 60); do
    if docker exec "$NAMENODE" hdfs dfsadmin -safemode get 2>/dev/null | grep -qi 'Safe mode is OFF'; then
        break
    fi
    sleep 2
done

docker exec "$NAMENODE" hdfs dfs -chmod -R 777 /taxi /user/hive/warehouse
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
echo "[3/5] Creating taxi_db database..."
docker exec "$HIVESERVER" $BEELINE \
    -e "CREATE DATABASE IF NOT EXISTS taxi_db COMMENT 'NYC Taxi Analytics — CO5173';"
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
echo " Tables and Views in taxi_db:"
echo "============================================================"
docker exec "$HIVESERVER" $BEELINE \
    -e "USE taxi_db; SHOW TABLES;"

echo ""
echo "============================================================"
echo " Schema initialization complete."
echo " Next step: run 'bash apps/ingest/01_upload_raw_to_hdfs.sh'"
echo "============================================================"
