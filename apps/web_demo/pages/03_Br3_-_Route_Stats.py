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


REQ_TITLE = "Br3 - Route Stats"
REQ_SUBTITLE = "Route statistics by time_slot; top routes by trip count."


def main() -> None:
    configure_demo_page()
    render_project_header()
    st.title(REQ_TITLE)
    st.caption(REQ_SUBTITLE)

    ctx = get_context()
    fqn = f"{ctx.hive_db}.route_stats"

    try:
        slots = cached_read_sql(
            f"SELECT DISTINCT time_slot FROM {fqn} WHERE time_slot IS NOT NULL ORDER BY time_slot"
        )["time_slot"].astype(str).tolist()
    except Exception:
        slots = []

    st.subheader("Filters")
    with st.container():
        c1, c2 = st.columns([1, 2])
        with c1:
            top_n = st.slider("Top routes", min_value=5, max_value=50, value=20, step=1)
        with c2:
            time_slot = st.selectbox("time_slot", options=["(all)"] + slots, index=0)

    st.divider()
    where = "1=1"
    if time_slot != "(all)":
        slot_esc = time_slot.replace("'", "''")
        where = f"time_slot = '{slot_esc}'"

    try:
        summary = cached_read_sql(
            f"""
            SELECT
              COUNT(1) AS n,
              SUM(CAST(trip_count AS BIGINT)) AS total_trips
            FROM {fqn}
            WHERE {where}
            """
        ).iloc[0]
    except Exception as e:
        st.error(f"Could not query `{fqn}`.")
        render_exception(e)
        return

    k1, k2, k3 = st.columns(3)
    k1.metric("Rows", f"{int(summary['n']):,}")
    k2.metric("Total trips", f"{int(summary['total_trips'] or 0):,}")
    k3.metric("time_slot", time_slot)

    st.subheader("Chart")
    try:
        tz = f"{ctx.hive_db}.taxi_zone"
        top = cached_read_sql(
            f"""
            SELECT
              CONCAT(
                COALESCE(pu.zone_name, CAST(r.pickup_zone_id AS STRING)),
                ' → ',
                COALESCE(dz.zone_name, CAST(r.dropoff_zone_id AS STRING))
              ) AS route_label,
              r.trip_count
            FROM {fqn} r
            LEFT JOIN {tz} pu ON r.pickup_zone_id = pu.zone_id
            LEFT JOIN {tz} dz ON r.dropoff_zone_id = dz.zone_id
            WHERE {where}
            ORDER BY r.trip_count DESC
            LIMIT {int(top_n)}
            """
        )
        fig = px.bar(
            top,
            x="route_label",
            y="trip_count",
            labels={"route_label": "route", "trip_count": "trips"},
        )
        fig.update_layout(xaxis_tickangle=-45, height=480, margin=dict(b=160))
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
            WHERE {where}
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
