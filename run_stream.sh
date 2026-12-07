#!/usr/bin/env bash
# =============================================================================
# run_stream.sh — Streaming demo helpers (simulator + Spark Structured Streaming)
#
# IMPORTANT: run `bash run_batch.sh` first so Hive/HDFS are initialized.
#
# Subcommands:
#   all                Run BR4 + BR5 + BR6 in ONE SparkSession (recommended).
#                      Uses ~1/3 the RAM of running 3 separate drivers and
#                      is stable on Docker Desktop. Ctrl+C stops all 3.
#   br4 | br5 | br6    Run a single streaming job in its own driver.
#                      Use this only for isolated debugging — heavier on RAM.
#   sim [on|off]       Start/stop the Kafka simulator container.
#   stop               Kill all running streaming drivers (host + container).
#   reset              Stop streams, then restart spark-master, spark-worker,
#                      hive-metastore, hiveserver, web-demo. Use when Streamlit
#                      has lost its HiveServer2 connection.
#   status             Print what streaming queries are currently active.
#   clear-br456        Stop streams + delete BR4/5/6 HDFS checkpoints, Parquet sinks,
#                      and Kafka topics bus.br4.* / br5 / br6 (so earliest does not
#                      replay millions of old messages). Then: all -> sim on.
#
# Typical demo flow:
#   bash run_batch.sh                  # one-time setup
#   bash run_stream.sh all             # start BR4+BR5+BR6 FIRST (writes Hive tables)
#   bash run_stream.sh sim on          # then replay Kafka from data/archive/sample.json
#   # -> http://localhost:8501 — BR4/BR5/BR6 pages read Parquet behind bus_db.* streaming tables
#   # Ctrl+C stops streaming. If pages stay empty: run `bash run_stream.sh clear-br456`
#   # then `all` again (checkpoint + sink reset).
#   bash run_stream.sh sim off         # optional: stop simulator container
#
# Clean slate (no data in web demo / Kafka UI shows huge old backlog):
#   bash run_stream.sh clear-br456     # HDFS + Kafka topics (see subcommand above)
#   bash run_stream.sh all             # streaming (earliest → only new sim traffic)
#   bash run_stream.sh sim on          # republish ~1k trips; F5 Streamlit
# =============================================================================

set -euo pipefail

# Prevent Git Bash (MSYS2 on Windows) from converting container/HDFS POSIX paths
export MSYS_NO_PATHCONV=1
export MSYS2_ARG_CONV_EXCL="*"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$REPO_ROOT"

SPARK_SUBMIT="docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077"

# Unified driver: 2 cores is enough for 3 FAIR-scheduled streaming queries.
SPARK_ALL="$SPARK_SUBMIT \
    --conf spark.scheduler.mode=FAIR \
    --conf spark.cores.max=2 \
    --conf spark.executor.cores=1 \
    --conf spark.executor.memory=1536m \
    --conf spark.driver.memory=1g"

# Single-stream driver: tighter limits since only one query runs.
SPARK_ONE="$SPARK_SUBMIT \
    --conf spark.cores.max=2 \
    --conf spark.executor.cores=1 \
    --conf spark.executor.memory=1536m \
    --conf spark.driver.memory=1g"

ensure_kafka_topics() {
    if docker exec kafka rpk topic list >/dev/null 2>&1; then
        docker exec kafka rpk topic create \
            bus.br4.waypoints bus.br5.headway bus.br6.fleet_status \
            -p 6 -r 1 >/dev/null 2>&1 || true
    fi
}

stream_all() {
    ensure_kafka_topics
    echo "→ Starting unified streaming driver (BR4 + BR5 + BR6)..."
    echo "  1 driver JVM, 1 executor shared, FAIR scheduler."
    echo "  Ctrl+C to stop all 3 queries."
    exec $SPARK_ALL /opt/spark/apps/streaming/run_all_streams.py
}

stream_one() {
    local which="$1"
    local script
    case "$which" in
        br4) script="/opt/spark/apps/streaming/br4_realtime_trip_monitoring.py" ;;
        br5) script="/opt/spark/apps/streaming/br5_dynamic_surge_pricing_trigger.py" ;;
        br6) script="/opt/spark/apps/streaming/br6_fleet_utilization.py" ;;
        *) echo "Unknown stream: $which (use br4|br5|br6)"; exit 1 ;;
    esac
    ensure_kafka_topics
    echo "→ Starting streaming $which in isolated driver."
    echo "  Ctrl+C to stop."
    exec $SPARK_ONE "$script"
}

sim_control() {
    local action="${1:-on}"
    case "$action" in
        on)
            echo "→ Starting Kafka simulator (demo-mode: MODE=rate, WINDOW_MINUTES=15)..."
            docker compose up -d --build simulator
            echo "  ✓ Simulator running. Check logs: docker logs -f simulator"
            ;;
        off)
            echo "→ Stopping Kafka simulator..."
            docker compose stop simulator
            echo "  ✓ Simulator stopped. Streaming jobs will idle (no new events)."
            ;;
        *)
            echo "Usage: bash run_stream.sh sim [on|off]"; exit 1 ;;
    esac
}

stop_streams() {
    echo "→ Killing host-side spark-submit drivers..."
    if command -v pkill >/dev/null 2>&1; then
        pkill -f "spark-submit.*apps/streaming" 2>/dev/null || true
    fi
    echo "→ Killing streaming processes inside spark-master container..."
    docker exec spark-master bash -c "pkill -f 'apps/streaming' || true" 2>/dev/null || true
    echo "  ✓ Done."
}

reset_stack() {
    stop_streams
    echo "→ Restarting spark-master, spark-worker, hive-metastore, hiveserver, web-demo..."
    docker compose restart spark-master spark-worker hive-metastore hiveserver web-demo
    echo "→ Waiting 30s for HiveServer2 to accept connections..."
    sleep 30
    echo "  ✓ Stack reset. Web demo: http://localhost:8501"
}

show_status() {
    echo "── Spark applications currently running on the cluster ─────────"
    docker exec spark-master python3 -c '
import json, urllib.request
with urllib.request.urlopen("http://localhost:8080/json/", timeout=5) as r:
    d = json.loads(r.read().decode("utf-8"))
apps = d.get("activeapps", [])
if not apps:
    print("  (none)")
else:
    for a in apps:
        print(f"  {a[\"name\"]}  (cores {a[\"cores\"]}, mem {a[\"memoryperslave\"]}MB, state {a[\"state\"]})")
' 2>/dev/null || echo "  (spark-master not reachable)"
    echo ""
    echo "── Streaming-related containers ────────────────────────────────"
    docker ps --format '  {{.Names}}  {{.Status}}' | grep -E "simulator|spark-|kafka|web-demo|hive" || true
}

# Lines printed for `run_stream.sh` with no args / -h / unknown (keep through closing banner line).
_stream_help() { sed -n '2,37p' "$0"; }

clear_br456_data() {
    stop_streams
    echo ""
    echo "→ Xóa checkpoint + thư mục Parquet sink BR4/BR5/BR6 trên HDFS (namenode)..."
    docker exec namenode hdfs dfs -rm -r -f \
        /bus/checkpoints/br4 \
        /bus/checkpoints/br5 \
        /bus/checkpoints/br6 \
        /bus/stream/bus_event \
        /bus/stream/route_headway \
        /bus/stream/fleet_status \
        2>/dev/null || true
    echo "  ✓ Đã xóa (lệnh idempotent: không lỗi nếu thư mục chưa tồn tại)."
    echo ""
    echo "→ Xóa Kafka topics BR4/BR5/BR6 (tránh earliest đọc lại hàng triệu bản ghi cũ)..."
    if docker exec kafka rpk topic list &>/dev/null; then
        for _t in bus.br4.waypoints bus.br5.headway bus.br6.fleet_status; do
            docker exec kafka rpk topic delete "$_t" &>/dev/null || true
        done
        echo "  ✓ Đã xóa topic."
        # Spark subscribe() fails with UnknownTopicOrPartition if topics do not exist yet.
        # Recreate empty topics (same -p/-r as apps/simulator/kafka_replay.py defaults) so
        # `run_stream.sh all` can start before `sim on`.
        echo "→ Tạo lại topic Kafka rỗng (6 partitions, RF=1)..."
        docker exec kafka rpk topic create \
            bus.br4.waypoints bus.br5.headway bus.br6.fleet_status \
            -p 6 -r 1 &>/dev/null || true
        echo "  ✓ Topics sẵn sàng cho streaming; simulator vẫn có thể ghi thêm sau."
    else
        echo "  ⚠ Bỏ qua: container \`kafka\` không chạy hoặc không có rpk."
    fi
    echo ""
    echo "── Bước tiếp theo (demo sạch) ───────────────────────────────────"
    echo "  1) bash run_stream.sh all          # bật streaming (Kafka: earliest → topic gần trống)"
    echo "  2) bash run_stream.sh sim on       # đẩy lại batch demo (~1k trips)"
    echo "  3) Mở http://localhost:8501 — F5 hoặc docker compose restart web-demo"
    echo ""
    echo "Lưu ý: nếu chỉ xóa HDFS mà không xóa Kafka, earliest vẫn replay toàn bộ topic → lâu/kẹt."
}

if [[ $# -eq 0 ]]; then
    _stream_help
    exit 0
fi

case "$1" in
    all) stream_all ;;
    br4|br5|br6) stream_one "$1" ;;
    sim) sim_control "${2:-on}" ;;
    stop) stop_streams ;;
    reset) reset_stack ;;
    status) show_status ;;
    clear-br456) clear_br456_data ;;
    -h|--help) _stream_help; exit 0 ;;
    *) echo "Unknown subcommand: $1"; _stream_help; exit 1 ;;
esac
