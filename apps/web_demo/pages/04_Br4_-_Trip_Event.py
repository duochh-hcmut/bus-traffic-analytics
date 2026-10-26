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


REQ_TITLE = "Br4 - Trip Event"
REQ_SUBTITLE = "Recent trip events (severity filter) and counts by pickup zone."


def main() -> None:
    configure_demo_page()
    render_project_header()
    st.title(REQ_TITLE)
    st.caption(REQ_SUBTITLE)

    ctx = get_context()
    fqn = f"{ctx.hive_db}.trip_event"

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
        anom = int(recent["anomaly_flag"].astype(bool).sum()) if "anomaly_flag" in recent.columns else 0
        k2.metric("Anomalies (recent)", f"{anom:,}")
    except Exception:
        k2.metric("Anomalies (recent)", "N/A")
    k3.metric("severity", severity)

    st.subheader("Chart")
    st.caption("Event counts by pickup zone (join `trip` → `taxi_zone` on `trip_id`).")
    try:
        trip_tbl = f"{ctx.hive_db}.trip"
        tz_tbl = f"{ctx.hive_db}.taxi_zone"
        te_sql = sql_streaming_recent_projection(
            fqn=fqn,
            ts_col="event_timestamp",
            where_sql=sev_filter,
            limit_n=int(recent_n),
            projection_sql="trip_id, event_timestamp",
        )
        by_zone = cached_read_sql_stream(
            f"""
            SELECT zone_label, COUNT(1) AS n
            FROM (
              SELECT
                CASE
                  WHEN t.pickup_zone_id IS NULL THEN 'Unknown (no trip match)'
                  ELSE CONCAT(
                    COALESCE(tz.zone_name, CAST(t.pickup_zone_id AS STRING)),
                    ' (',
                    COALESCE(tz.borough, '?'),
                    ')'
                  )
                END AS zone_label
              FROM ({te_sql}) te
              LEFT JOIN {trip_tbl} t ON te.trip_id = t.trip_id
              LEFT JOIN {tz_tbl} tz ON t.pickup_zone_id = tz.zone_id
            ) x
            GROUP BY zone_label
            ORDER BY n DESC
            """
        )
        fig = px.bar(
            by_zone,
            x="zone_label",
            y="n",
            labels={"zone_label": "pickup zone", "n": "events"},
        )
        fig.update_layout(xaxis_tickangle=-45, height=480, margin=dict(b=140))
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
