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


REQ_TITLE = "Br6 - Fleet Status"
REQ_SUBTITLE = "Fleet utilization over recent windows; top zones by active_pct."


def main() -> None:
    configure_demo_page()
    render_project_header()
    st.title(REQ_TITLE)
    st.caption(REQ_SUBTITLE)

    ctx = get_context()
    fqn = f"{ctx.hive_db}.fleet_status"

    with st.sidebar:
        auto_refresh = st.toggle("Auto-refresh", value=False, help=f"Reload every {CACHE_TTL_STREAM}s")

    st.subheader("Filters")
    with st.container():
        c1, c2 = st.columns([1, 2])
        with c1:
            recent_n = st.slider("Recent windows", min_value=500, max_value=50000, value=5000, step=500)
        with c2:
            top_n = st.slider("Top zones", min_value=5, max_value=50, value=20, step=1)

    st.divider()
    try:
        recent = cached_read_sql_stream(
            sql_streaming_recent_star(
                fqn=fqn,
                ts_col="window_end",
                where_sql="1=1",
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
        avg_active = float(recent["active_pct"].mean()) if "active_pct" in recent.columns else 0.0
        k2.metric("Avg active % (recent)", f"{avg_active:.1%}")
    except Exception:
        k2.metric("Avg active % (recent)", "N/A")
    try:
        avg_idle = float(recent["idle_pct"].mean()) if "idle_pct" in recent.columns else 0.0
        k3.metric("Avg idle % (recent)", f"{avg_idle:.1%}")
    except Exception:
        k3.metric("Avg idle % (recent)", "N/A")

    st.subheader("Chart")
    try:
        tz = f"{ctx.hive_db}.taxi_zone"
        sub_sql = sql_streaming_recent_projection(
            fqn=fqn,
            ts_col="window_end",
            where_sql="1=1",
            limit_n=int(recent_n),
            projection_sql="zone_id, active_pct, window_end",
        )
        top = cached_read_sql_stream(
            f"""
            SELECT
              CAST(sub.zone_id AS INT) AS zone_id,
              CONCAT(
                COALESCE(MAX(t.zone_name), CAST(sub.zone_id AS STRING)),
                ' (',
                COALESCE(MAX(t.borough), '?'),
                ')'
              ) AS zone_label,
              AVG(CAST(sub.active_pct AS DOUBLE)) AS avg_active_pct
            FROM ({sub_sql}) sub
            LEFT JOIN {tz} t ON sub.zone_id = t.zone_id
            GROUP BY sub.zone_id
            ORDER BY avg_active_pct DESC
            LIMIT {int(top_n)}
            """
        )
        fig = px.bar(
            top,
            x="zone_label",
            y="avg_active_pct",
            labels={"zone_label": "zone", "avg_active_pct": "avg active %"},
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
