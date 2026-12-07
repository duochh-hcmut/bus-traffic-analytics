#!/usr/bin/env bash
# =============================================================================
# collect_perf_metrics.sh — Ghi số đo hiệu năng phục vụ báo cáo (tables 10.2.x)
#
# Yêu cầu: cluster đã `docker compose up`, spark-master healthy.
#
# Chế độ mặc định (nhanh, không ghi đè dữ liệu):
#   bash apps/quality/collect_perf_metrics.sh
#   → Chỉ đo thời gian COUNT(*) trên các bảng Hive hiện có + parse simulator env
#   → Append log vào docs/perf_metrics_for_report.md trong khối PERF_RUN_LOG
#
# Chế độ đo full job (lâu, chạy lại pipeline Spark — chỉ khi cần):
#   RUN_SPARK_JOBS=1 bash apps/quality/collect_perf_metrics.sh
#
# Biến môi trường:
#   REPORT_MD  (default: docs/perf_metrics_for_report.md)
# =============================================================================

set -euo pipefail

# Prevent Git Bash (MSYS2 on Windows) from converting container/HDFS POSIX paths
export MSYS_NO_PATHCONV=1
export MSYS2_ARG_CONV_EXCL="*"

TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/bus-perf.XXXXXX")"
trap 'rm -rf "$TMP_DIR"' EXIT

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT"
REPORT_MD="${REPORT_MD:-docs/perf_metrics_for_report.md}"

SPARK_SQL=(docker exec spark-master /opt/spark/bin/spark-sql --master "spark://spark-master:7077")
SPARK_SUBMIT=(docker exec spark-master /opt/spark/bin/spark-submit --master "spark://spark-master:7077")

log_block() {
  local tag="$1"
  shift
  local start end sec
  start=$(date +%s)
  "$@" >"$TMP_DIR/perf_${tag}.out" 2>&1 || true
  end=$(date +%s)
  sec=$((end - start))
  echo ""
  echo "### ${tag}"
  echo "- **Latency (wall):** ${sec}s"
  echo "- **Last lines (stdout/stderr):**"
  echo '```'
  tail -n 15 "$TMP_DIR/perf_${tag}.out" | sed 's/^/  /'
  echo '```'
}

count_table() {
  local table="$1"
  local start end sec val out
  start=$(date +%s)
  out=$("${SPARK_SQL[@]}" --outputformat csv -e "SELECT COUNT(1) AS c FROM ${table};" 2>&1) || true
  end=$(date +%s)
  sec=$((end - start))
  # CSV body: prefer a whole line that is only digits (COUNT result).
  # grep returns 1 when there is no match — with set -e + pipefail that would
  # abort the script unless each extraction is guarded.
  val=$(echo "$out" | grep -E '^[0-9]+$' | tail -n 1) || true
  if [[ -z "$val" ]]; then
    val=$(echo "$out" | grep -oE '[0-9]{3,}' | tail -n 1) || true
  fi
  [[ -z "$val" ]] && val="NA"
  echo "- **${table}** COUNT: ${val} (query wall: ${sec}s)"
  if [[ "$val" =~ ^[0-9]+$ && "$sec" -gt 0 ]]; then
    awk -v c="$val" -v s="$sec" 'BEGIN { printf "- **Throughput (approx. scan):** %.0f rows/s (COUNT scan only; not full job write)\n", c/s }'
  fi
}

parse_compose_sim() {
  # Defaults if grep misses
  local f="${ROOT}/docker-compose.yml"
  local mode max_rate win max_events
  mode=$(grep -E '^[[:space:]]+- MODE=' "$f" | head -n 1 | sed 's/.*MODE=//' | tr -d ' "\r' || echo "rate")
  max_rate=$(grep -E '^[[:space:]]+- MAX_RATE=' "$f" | head -n 1 | sed 's/.*MAX_RATE=//' | tr -d ' "\r' || echo "1500")
  win=$(grep -E '^[[:space:]]+- WINDOW_MINUTES=' "$f" | head -n 1 | sed 's/.*WINDOW_MINUTES=//' | tr -d ' "\r' || echo "15")
  max_events=$(grep -E '^[[:space:]]+- MAX_EVENTS=' "$f" | head -n 1 | sed 's/.*MAX_EVENTS=//' | tr -d ' "\r' || echo "50000")
  echo "$mode" "$max_rate" "$win" "$max_events"
}

run_appendix() {
  local ts mode max_rate win max_trips
  ts=$(date -u +"%Y-%m-%dT%H:%M:%SZ")
  if ! docker info >/dev/null 2>&1; then
    echo "collect_perf_metrics: cannot reach Docker (daemon stopped or no permission on the socket). Hive COUNT rows will be NA until Docker works." >&2
  fi
  read -r mode max_rate win max_trips <<<"$(parse_compose_sim)"

  # Per trip: 1 msg BR4 + 1 BR5 + 2 BR6 = 4 events (see kafka_replay.py)
  local trips_per_s="$max_rate"
  local ev4 ev5 ev6
  ev4="$trips_per_s"
  ev5="$trips_per_s"
  ev6="$trips_per_s"

  {
    echo ""
    echo "## Auto-generated run log"
    echo ""
    echo "_Generated: ${ts} — host: $(hostname)_"
    echo ""
    echo "### Hive COUNT(*) timing (read-only; đại diện throughput đọc mart/core)"
    count_table "bus_db.bus_waypoint"
    count_table "bus_db.bus_waypoint_cleaned"
    count_table "bus_db.demand_heatmap"
    count_table "bus_db.route_operations"
    count_table "bus_db.route_stats"
    echo ""
    echo "### Simulator (từ docker-compose.yml)"
    echo "- **MODE:** ${mode}"
    echo "- **MAX_RATE (events/s cap):** ${max_rate}"
    echo "- **WINDOW_MINUTES (event slice):** ${win}"
    echo "- **MAX_EVENTS:** ${max_trips}"
    echo "- **Kafka window replayed (calendar span of slice):** ${win} min (cùng WINDOW_MINUTES)"
    echo "- **Events/s (ước tính tối đa, MODE=rate, đạt cap):** BR4 ≈ ${ev4}/s; BR5 ≈ ${ev5}/s; BR6 ≈ ${ev6}/s (1+1+1 messages per waypoint)"
    echo "- **Micro-batch interval (Spark default processing):** quan sát Spark Structured Streaming UI (driver :404x) khi chạy \`run_stream.sh all\`; thường vài giây–vài chục giây tùy tải Docker — điền tay vào bảng chính nếu cần."
    echo ""

    if [[ "${RUN_SPARK_JOBS:-0}" == "1" ]]; then
      echo "### Full job wall time (RUN_SPARK_JOBS=1 — chạy lại job)"
      log_block "02_ingest" "${SPARK_SUBMIT[@]}" /opt/spark/apps/ingest/02_ingest.py
      log_block "00_data_cleaning" "${SPARK_SUBMIT[@]}" /opt/spark/apps/batch/00_data_cleaning.py
      log_block "br1_demand_heatmap" "${SPARK_SUBMIT[@]}" /opt/spark/apps/batch/br1_demand_heatmap.py
      log_block "br2_zone_based_revenue" "${SPARK_SUBMIT[@]}" /opt/spark/apps/batch/br2_zone_based_revenue.py
      log_block "br3_route_optimization" "${SPARK_SUBMIT[@]}" /opt/spark/apps/batch/br3_route_optimization_data_preparation.py
    else
      echo "_SKIP full job timing (set \`RUN_SPARK_JOBS=1\` to measure ingest/clean/batch wall time)._"
    fi
  } > "$TMP_DIR/perf_appendix.md"

  # Replace block PERF_RUN_LOG in REPORT_MD
  if [[ ! -f "$REPORT_MD" ]]; then
    echo "Missing $REPORT_MD — create it from repo template first." >&2
    exit 1
  fi
  awk -v incfile="$TMP_DIR/perf_appendix.md" '
    /^<!-- PERF_RUN_LOG_START -->$/ {
      print
      while ((getline line < incfile) > 0) print line
      close(incfile)
      skip=1
      next
    }
    /^<!-- PERF_RUN_LOG_END -->$/ { skip=0; print; next }
    skip==1 { next }
    { print }
  ' "$REPORT_MD" > "${REPORT_MD}.new" && mv "${REPORT_MD}.new" "$REPORT_MD"
  echo "Updated PERF_RUN_LOG in $REPORT_MD"
}

run_appendix
