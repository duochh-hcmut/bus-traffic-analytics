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

REQ_TITLE = "Br5 - Route Headway & Bunching"
REQ_SUBTITLE = "Real-time bus headway & bunching alerts over 5-minute windows (bus_db.route_headway)."


def main() -> None:
    configure_demo_page()
    render_project_header()
    st.title(REQ_TITLE)
    st.caption(REQ_SUBTITLE)

    ctx = get_context()
    fqn = f"{ctx.hive_db}.route_headway"

    with st.sidebar:
        auto_refresh = st.toggle("Auto-refresh", value=False, help=f"Reload every {CACHE_TTL_STREAM}s")

    st.subheader("Filters")
    with st.container():
        c1, c2, c3 = st.columns([1, 1, 2])
        with c1:
            recent_n = st.slider("Recent windows", min_value=500, max_value=20000, value=5000, step=500)
        with c2:
            only_bunched = st.checkbox("Only bunching alerts", value=False)
        with c3:
            top_n = st.slider("Top routes", min_value=5, max_value=50, value=20, step=1)

    st.divider()
    bunch_filter = "bunching_flag = 1" if only_bunched else "1=1"

    try:
        recent = cached_read_sql_stream(
            sql_streaming_recent_star(
                fqn=fqn,
                ts_col="window_end",
                where_sql=bunch_filter,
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
        bunched = int((recent["bunching_flag"].astype(int) == 1).sum()) if "bunching_flag" in recent.columns else 0
        k2.metric("Bunching alerts (recent)", f"{bunched:,}")
    except Exception:
        k2.metric("Bunching alerts (recent)", "N/A")
    try:
        avg_hw = float(recent["avg_headway_min"].mean()) if "avg_headway_min" in recent.columns and len(recent) > 0 else 0.0
        k3.metric("Avg headway (min)", f"{avg_hw:.2f}")
    except Exception:
        k3.metric("Avg headway (min)", "N/A")

    st.subheader("Chart")
    try:
        sub_sql = sql_streaming_recent_projection(
            fqn=fqn,
            ts_col="window_end",
            where_sql=bunch_filter,
            limit_n=int(recent_n),
            projection_sql="route_no, active_buses, avg_speed_kmh",
        )
        top = cached_read_sql_stream(
            f"""
            SELECT
              route_no,
              MAX(CAST(active_buses AS INT)) AS max_active_buses,
              ROUND(AVG(CAST(avg_speed_kmh AS DOUBLE)), 2) AS avg_speed_kmh
            FROM ({sub_sql}) sub
            GROUP BY route_no
            ORDER BY max_active_buses DESC
            LIMIT {int(top_n)}
            """
        )
        fig = px.bar(
            top,
            x="route_no",
            y="max_active_buses",
            hover_data=["avg_speed_kmh"],
            labels={"route_no": "route", "max_active_buses": "peak active buses"},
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
