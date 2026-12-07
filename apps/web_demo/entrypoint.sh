#!/usr/bin/env bash
set -euo pipefail

# Ensure pyspark is importable when running plain python/streamlit (not spark-submit).
SPARK_HOME="${SPARK_HOME:-/opt/spark}"
PY4J_ZIP="$(ls -1 "${SPARK_HOME}/python/lib"/py4j-*-src.zip "${SPARK_HOME}/python/lib"/py4j-*.zip 2>/dev/null | head -n 1 || true)"

if [[ -z "${PY4J_ZIP}" ]]; then
  echo "ERROR: Could not locate py4j zip under ${SPARK_HOME}/python/lib"
  echo "       Contents:"
  ls -la "${SPARK_HOME}/python/lib" || true
  exit 1
fi

export PYTHONPATH="${SPARK_HOME}/python:${PY4J_ZIP}:${PYTHONPATH:-}"

HIVESERVER_HOST="${HIVESERVER_HOST:-hiveserver}"
HIVESERVER_PORT="${HIVESERVER_PORT:-10000}"
WAIT_SECONDS="${HIVESERVER_WAIT_SECONDS:-180}"

echo "[web-demo] Waiting for HiveServer2 at ${HIVESERVER_HOST}:${HIVESERVER_PORT} (up to ${WAIT_SECONDS}s)..."
for _ in $(seq 1 "${WAIT_SECONDS}"); do
  if (echo >"/dev/tcp/${HIVESERVER_HOST}/${HIVESERVER_PORT}") >/dev/null 2>&1; then
    echo "[web-demo] HiveServer2 port is open."
    break
  fi
  sleep 1
done

if ! (echo >"/dev/tcp/${HIVESERVER_HOST}/${HIVESERVER_PORT}") >/dev/null 2>&1; then
  echo "ERROR: Timed out waiting for HiveServer2 at ${HIVESERVER_HOST}:${HIVESERVER_PORT}"
  exit 1
fi

exec streamlit run /opt/spark/apps/web_demo/streamlit_app.py \
  --server.address=0.0.0.0 \
  --server.port=8501

