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


REQ_TITLE = "Br5 - Surge Zone"
REQ_SUBTITLE = "Surge pricing over recent windows; filter triggered rows; top zones by demand/supply ratio."


def main() -> None:
    configure_demo_page()
    render_project_header()
    st.title(REQ_TITLE)
    st.caption(REQ_SUBTITLE)

    ctx = get_context()
    fqn = f"{ctx.hive_db}.surge_zone"

    with st.sidebar:
        auto_refresh = st.toggle("Auto-refresh", value=False, help=f"Reload every {CACHE_TTL_STREAM}s")

    st.subheader("Filters")
    with st.container():
        c1, c2, c3 = st.columns([1, 1, 2])
        with c1:
            recent_n = st.slider("Recent windows", min_value=500, max_value=20000, value=5000, step=500)
        with c2:
            only_triggered = st.checkbox("Only triggered", value=True)
        with c3:
            top_n = st.slider("Top zones", min_value=5, max_value=50, value=20, step=1)

    st.divider()
    trig_filter = "1=1"
    if only_triggered:
        trig_filter = "trigger_flag = true"

    try:
        recent = cached_read_sql_stream(
            sql_streaming_recent_star(
                fqn=fqn,
                ts_col="window_end",
                where_sql=trig_filter,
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
        trig = int(recent["trigger_flag"].astype(bool).sum()) if "trigger_flag" in recent.columns else 0
        k2.metric("Triggered (recent)", f"{trig:,}")
    except Exception:
        k2.metric("Triggered (recent)", "N/A")
    try:
        mx = float(recent["demand_supply_ratio"].max()) if "demand_supply_ratio" in recent.columns else 0.0
        k3.metric("Max ratio (recent)", f"{mx:.2f}")
    except Exception:
        k3.metric("Max ratio (recent)", "N/A")

    st.subheader("Chart")
    try:
        tz = f"{ctx.hive_db}.taxi_zone"
        sub_sql = sql_streaming_recent_projection(
            fqn=fqn,
            ts_col="window_end",
            where_sql=trig_filter,
            limit_n=int(recent_n),
            projection_sql="zone_id, demand_supply_ratio, window_end",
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
              MAX(CAST(sub.demand_supply_ratio AS DOUBLE)) AS max_ratio
            FROM ({sub_sql}) sub
            LEFT JOIN {tz} t ON sub.zone_id = t.zone_id
            GROUP BY sub.zone_id
            ORDER BY max_ratio DESC
            LIMIT {int(top_n)}
            """
        )
        fig = px.bar(
            top,
            x="zone_label",
            y="max_ratio",
            labels={"zone_label": "zone", "max_ratio": "max ratio"},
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
