from __future__ import annotations

import plotly.express as px
import streamlit as st

from apps.web_demo.ui_common import (
    CACHE_TTL_STREAM,
    cached_read_sql_stream,
    configure_demo_page,
    get_context,
    preview_block,
    render_exception,
    render_project_header,
    sql_streaming_recent_projection,
    sql_streaming_recent_star,
)

REQ_TITLE = "Br4 - Bus Telemetry Events"
REQ_SUBTITLE = "Recent bus telemetry & anomaly alerts (speeding, prolonged_idle, out_of_bounds) from bus_db.bus_event."


def main() -> None:
    configure_demo_page()
    render_project_header()
    st.title(REQ_TITLE)
    st.caption(REQ_SUBTITLE)

    ctx = get_context()
    fqn = f"{ctx.hive_db}.bus_event"

    with st.sidebar:
        auto_refresh = st.toggle("Auto-refresh", value=False, help=f"Reload every {CACHE_TTL_STREAM}s")

    try:
        severities = cached_read_sql_stream(
            f"SELECT DISTINCT severity FROM {fqn} WHERE severity IS NOT NULL ORDER BY severity"
        )["severity"].astype(str).tolist()
    except Exception:
        severities = []

    st.subheader("Filters")
    with st.container():
        c1, c2 = st.columns([1, 2])
        with c1:
            recent_n = st.slider("Recent events", min_value=500, max_value=10000, value=2000, step=500)
        with c2:
            severity = st.selectbox("severity", options=["(all)"] + severities, index=0)

    st.divider()
    sev_filter = "1=1"
    if severity != "(all)":
        sev_esc = severity.replace("'", "''")
        sev_filter = f"severity = '{sev_esc}'"

    try:
        recent = cached_read_sql_stream(
            sql_streaming_recent_star(
                fqn=fqn,
                ts_col="event_timestamp",
                where_sql=sev_filter,
                limit_n=int(recent_n),
            )
        )
    except Exception as e:
        st.error(f"Could not query `{fqn}`.")
        render_exception(e)
        return

    k1, k2, k3 = st.columns(3)
    k1.metric("Recent rows", f"{len(recent):,}")
    try:
        anom = int((recent["anomaly_flag"].astype(int) == 1).sum()) if "anomaly_flag" in recent.columns else 0
        k2.metric("Anomalies (recent)", f"{anom:,}")
    except Exception:
        k2.metric("Anomalies (recent)", "N/A")
    k3.metric("severity", severity)

    st.subheader("Chart")
    st.caption("Event counts by route_no and alert_type.")
    try:
        sub_sql = sql_streaming_recent_projection(
            fqn=fqn,
            ts_col="event_timestamp",
            where_sql=sev_filter,
            limit_n=int(recent_n),
            projection_sql="route_no, alert_type",
        )
        by_route = cached_read_sql_stream(
            f"""
            SELECT COALESCE(route_no, 'UNKNOWN') AS route_no, alert_type, COUNT(1) AS n
            FROM ({sub_sql}) sub
            GROUP BY COALESCE(route_no, 'UNKNOWN'), alert_type
            ORDER BY n DESC
            LIMIT 40
            """
        )
        fig = px.bar(
            by_route,
            x="route_no",
            y="n",
            color="alert_type",
            labels={"route_no": "route", "n": "events"},
        )
        fig.update_layout(xaxis_tickangle=-45, height=480, margin=dict(b=120))
        st.plotly_chart(fig, use_container_width=True)
    except Exception as e:
        st.info("Could not render chart (missing columns or SQL error).")
        render_exception(e)

    st.subheader("Raw preview")
    preview_block(recent, ctx.max_preview_rows)

    if auto_refresh:
        import time
        time.sleep(CACHE_TTL_STREAM)
        st.rerun()


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        st.error("Page render failed (SQL/runtime error).")
        render_exception(e)
