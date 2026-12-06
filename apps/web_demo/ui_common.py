from __future__ import annotations

import os
import re
from dataclasses import dataclass
from typing import Iterable

import pandas as pd
import streamlit as st

from apps.web_demo.hive_jdbc import HiveJdbcConfig

# Main content width cap (px) — wider than default centered column for charts.
_DEMO_PAGE_MAX_WIDTH_PX = 1024


def configure_demo_page() -> None:
    """
    Must be the first Streamlit call on each script run (including every page
    under pages/). Sets wide layout and caps main block width for clearer charts.
    """
    st.set_page_config(
        page_title="HCMC Bus Traffic Analytics Demo",
        layout="wide",
        initial_sidebar_state="expanded",
    )
    st.markdown(
        f"""
        <style>
        .block-container {{
            max-width: {_DEMO_PAGE_MAX_WIDTH_PX}px;
            margin-left: auto;
            margin-right: auto;
            padding-left: 1rem;
            padding-right: 1rem;
        }}
        </style>
        """,
        unsafe_allow_html=True,
    )


# Default TTL for cached JDBC queries (seconds).
# Batch tables change rarely → long TTL.  Streaming tables → short TTL.
CACHE_TTL_BATCH = 300
CACHE_TTL_STREAM = 15


@dataclass(frozen=True)
class WebDemoContext:
    hive_db: str
    max_preview_rows: int
    jdbc: HiveJdbcConfig


def render_project_header() -> None:
    st.markdown("#### HCMC Bus Telemetry & Traffic Analytics — Web Demo")
    st.caption("Streamlit + PySpark (local) + Hive metastore + HDFS (Docker Compose)")
    st.divider()


def get_context() -> WebDemoContext:
    hive_db = os.getenv("HIVE_DATABASE", "bus_db")
    max_preview_rows = safe_int_env("HIVE_QUERY_MAX_ROWS", 2000)
    jdbc = HiveJdbcConfig.from_env()
    return WebDemoContext(hive_db=hive_db, max_preview_rows=max_preview_rows, jdbc=jdbc)


def streaming_event_lookback_us() -> int:
    """
    Microsecond window before MAX(ts) for streaming UI queries.

    Append-only BR4/BR5/BR6 tables can grow to millions of rows; a bare
    ``ORDER BY ts DESC LIMIT n`` forces a global sort. Restricting to the last
    N days (by event/window time) keeps sort memory bounded.
    """
    days = safe_int_env("WEB_DEMO_STREAM_LOOKBACK_DAYS", 14)
    return max(1, days) * 86400000000  # days → microseconds (24h * 1e6)


def _sql_streaming_ts_floor_subquery(fqn: str, ts_col: str, where_sql: str, lb: int) -> str:
    """Scalar: MAX(ts) - lookback (NULL if empty). No WITH — safe inside nested subqueries."""
    return (
        f"(SELECT MAX({ts_col}) - CAST({lb} AS BIGINT) FROM {fqn} WHERE ({where_sql}))"
    )


def sql_streaming_recent_star(
    *,
    fqn: str,
    ts_col: str,
    where_sql: str,
    limit_n: int,
) -> str:
    """SELECT * … ORDER BY ts DESC LIMIT — time cut-off avoids global sort on full append table."""
    lb = streaming_event_lookback_us()
    floor_sq = _sql_streaming_ts_floor_subquery(fqn, ts_col, where_sql, lb)
    return f"""
SELECT *
FROM {fqn}
WHERE ({where_sql})
  AND {ts_col} >= {floor_sq}
ORDER BY {ts_col} DESC
LIMIT {int(limit_n)}
""".strip()


def sql_streaming_recent_projection(
    *,
    fqn: str,
    ts_col: str,
    where_sql: str,
    limit_n: int,
    projection_sql: str,
) -> str:
    """Subset columns … ORDER BY ts DESC LIMIT — same cut-off as sql_streaming_recent_star."""
    lb = streaming_event_lookback_us()
    floor_sq = _sql_streaming_ts_floor_subquery(fqn, ts_col, where_sql, lb)
    return f"""
SELECT {projection_sql}
FROM {fqn}
WHERE ({where_sql})
  AND {ts_col} >= {floor_sq}
ORDER BY {ts_col} DESC
LIMIT {int(limit_n)}
""".strip()


def safe_int_env(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(raw)
    except ValueError:
        return default


# Streaming sinks are rewritten under HDFS; Spark can keep a stale file index until refresh.
_STREAM_TABLE_SUFFIXES = ("bus_event", "route_headway", "fleet_status")


def _sql_refs_streaming_table(sql: str) -> bool:
    low = sql.lower()
    return any(re.search(rf"\b{re.escape(s)}\b", low) for s in _STREAM_TABLE_SUFFIXES)


def _refresh_streaming_hive_tables(spark) -> None:
    db = os.getenv("HIVE_DATABASE", "bus_db")
    for suffix in _STREAM_TABLE_SUFFIXES:
        try:
            spark.catalog.refreshTable(f"{db}.{suffix}")
        except Exception:
            pass


def _run_sql(sql: str) -> pd.DataFrame:
    """
    Execute SQL via the embedded Spark session (web-demo container).

    We avoid HiveServer2 JDBC here because this stack ships no YARN/MapReduce:
    HiveServer2 falls back to the MR engine for any aggregation (COUNT / SUM /
    GROUP BY), which fails with `return code 2 from MapRedTask`. Local Spark
    reads HDFS + the Hive metastore directly, sidestepping that engine entirely.
    """
    from apps.web_demo.spark_hive_client import SparkHiveConfig, get_spark_safe

    spark = get_spark_safe(SparkHiveConfig.from_env())
    if _sql_refs_streaming_table(sql):
        _refresh_streaming_hive_tables(spark)

    try:
        return spark.sql(sql).toPandas()
    except Exception as exc:
        msg = str(exc)
        if _sql_refs_streaming_table(sql) and (
            "FILE_NOT_EXIST" in msg or "File does not exist" in msg or "path does not exist" in msg.lower()
        ):
            _refresh_streaming_hive_tables(spark)
            return spark.sql(sql).toPandas()
        raise


@st.cache_data(ttl=CACHE_TTL_BATCH, show_spinner=False)
def cached_read_sql(sql: str) -> pd.DataFrame:
    """Cached SQL for batch (infrequently changing) data — runs via local Spark."""
    return _run_sql(sql)


@st.cache_data(ttl=CACHE_TTL_STREAM, show_spinner=False)
def cached_read_sql_stream(sql: str) -> pd.DataFrame:
    """Cached SQL (short TTL) for streaming tables — runs via local Spark."""
    return _run_sql(sql)


def has_cols(df: pd.DataFrame, cols: Iterable[str]) -> bool:
    s = set(df.columns)
    return all(c in s for c in cols)


def render_exception(e: Exception) -> None:
    msg = str(e)
    if "UnknownHostException" in msg and "namenode" in msg:
        st.error(
            "Could not resolve hostname `namenode`.\n\n"
            "Cause: the Hive metastore stores locations like `hdfs://namenode:9000/...`.\n\n"
            "Fix: run Streamlit **inside the Docker network** (the `web-demo` service).\n"
            "If you must run on the host: add `/etc/hosts` entries for `namenode` (and related services)."
        )
    elif "FILE_NOT_EXIST" in msg or "File does not exist" in msg:
        st.error(
            "HDFS Parquet for this streaming table was removed or replaced, but Spark still "
            "had a stale file list.\n\n"
            "**Try:** reload this page (F5). If it persists, run `bash run_stream.sh clear-br456`, "
            "then `bash run_stream.sh all`, then `bash run_stream.sh sim on`, and reload again."
        )
        st.exception(e)
    elif "OutOfMemoryError" in msg or "Java heap space" in msg:
        st.error(
            "Spark ran out of JVM heap (often: global sort / shuffle on very large streaming tables). "
            "This demo limits “recent” rows to a time window and raises driver memory — "
            "rebuild/restart the `web-demo` container. You can widen `WEB_DEMO_STREAM_LOOKBACK_DAYS` "
            "or `WEB_DEMO_SPARK_DRIVER_MEMORY` in `docker-compose.yml` if needed."
        )
        st.exception(e)
    else:
        st.exception(e)


def load_table(hive_db: str, table: str) -> pd.DataFrame:
    fqn = f"{hive_db}.{table}"
    return cached_read_sql(f"SELECT * FROM {fqn}")


def preview_block(df: pd.DataFrame, max_preview_rows: int) -> None:
    with st.expander("Raw preview", expanded=False):
        n = st.slider("Preview rows", min_value=100, max_value=max_preview_rows, value=500, step=100)
        pdf = df.head(int(n)).copy()
        st.dataframe(pdf, use_container_width=True, hide_index=True)

