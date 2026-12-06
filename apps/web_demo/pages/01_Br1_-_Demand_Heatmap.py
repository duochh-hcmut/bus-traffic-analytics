from __future__ import annotations

import plotly.express as px
import streamlit as st

from apps.web_demo.ui_common import (
    cached_read_sql,
    configure_demo_page,
    get_context,
    preview_block,
    render_exception,
    render_project_header,
)

REQ_TITLE = "Br1 - Route Ping Heatmap"
REQ_SUBTITLE = "Bus GPS ping density by hour and route (bus_db.demand_heatmap)."


def main() -> None:
    configure_demo_page()
    render_project_header()
    st.title(REQ_TITLE)
    st.caption(REQ_SUBTITLE)

    ctx = get_context()
    fqn = f"{ctx.hive_db}.demand_heatmap"

    try:
        routes = cached_read_sql(
            f"SELECT DISTINCT route_no FROM {fqn} WHERE route_no IS NOT NULL ORDER BY route_no"
        )["route_no"].astype(str).tolist()
    except Exception:
        routes = []

    try:
        all_dates = cached_read_sql(
            f"""
            SELECT DISTINCT CAST(period_date AS STRING) AS period_date
            FROM {fqn}
            WHERE period_date IS NOT NULL
            ORDER BY period_date DESC
            """
        )["period_date"].astype(str).tolist()
    except Exception:
        all_dates = []

    st.subheader("Filters")
    with st.container():
        c1, c2, c3 = st.columns([1, 2, 1])
        with c1:
            date_limit = st.slider("Recent dates", min_value=7, max_value=90, value=30, step=1)
        with c2:
            selected_routes = st.multiselect("Routes (route_no)", options=routes, default=[])
        with c3:
            dates = all_dates[:date_limit]
            selected_date = st.selectbox("period_date", options=["(all)"] + dates, index=0) if dates else "(all)"

    st.divider()

    where: list[str] = ["1=1"]
    if selected_date != "(all)":
        where.append(f"CAST(period_date AS STRING) = '{selected_date}'")
    if selected_routes:
        in_list = ",".join("'" + r.replace("'", "''") + "'" for r in selected_routes)
        where.append(f"route_no IN ({in_list})")

    where_sql = " AND ".join(where)

    try:
        summary = cached_read_sql(
            f"""
            SELECT
              COUNT(1) AS n,
              SUM(CAST(ping_count AS BIGINT)) AS total_pings,
              MAX(CAST(unique_buses AS INT)) AS max_buses
            FROM {fqn}
            WHERE {where_sql}
            """
        ).iloc[0]
    except Exception as e:
        st.error(f"Could not query `{fqn}`.")
        render_exception(e)
        return

    k1, k2, k3 = st.columns(3)
    k1.metric("Rows", f"{int(summary['n']):,}")
    k2.metric("Total pings", f"{int(summary['total_pings'] or 0):,}")
    k3.metric("period_date", selected_date)

    st.subheader("Chart")
    try:
        hourly = cached_read_sql(
            f"""
            SELECT hour_slot, SUM(CAST(ping_count AS BIGINT)) AS ping_count
            FROM {fqn}
            WHERE {where_sql}
            GROUP BY hour_slot
            ORDER BY hour_slot
            """
        )
        fig = px.bar(hourly, x="hour_slot", y="ping_count", labels={"hour_slot": "hour", "ping_count": "GPS pings"})
        st.plotly_chart(fig, use_container_width=True)
    except Exception as e:
        st.info("Could not render chart (missing columns or SQL error).")
        render_exception(e)

    st.subheader("Raw preview")
    try:
        preview = cached_read_sql(
            f"""
            SELECT *
            FROM {fqn}
            WHERE {where_sql}
            LIMIT {int(ctx.max_preview_rows)}
            """
        )
        preview_block(preview, ctx.max_preview_rows)
    except Exception as e:
        st.error("Could not load preview.")
        render_exception(e)


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        st.error("Page render failed (SQL/runtime error).")
        render_exception(e)
