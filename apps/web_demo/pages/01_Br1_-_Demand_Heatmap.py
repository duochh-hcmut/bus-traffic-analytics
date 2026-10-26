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


REQ_TITLE = "Br1 - Demand Heatmap"
REQ_SUBTITLE = "Trip demand by hour and area (zone/borough) on mart data."


def main() -> None:
    configure_demo_page()
    render_project_header()
    st.title(REQ_TITLE)
    st.caption(REQ_SUBTITLE)

    ctx = get_context()
    fqn = f"{ctx.hive_db}.demand_heatmap"

    # Pre-fetch filter options (cached — avoids repeated JDBC round-trips on every rerun)
    try:
        boroughs = cached_read_sql(
            f"SELECT DISTINCT borough FROM {fqn} WHERE borough IS NOT NULL ORDER BY borough"
        )["borough"].astype(str).tolist()
    except Exception:
        boroughs = []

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

    try:
        zone_dim = cached_read_sql(
            f"SELECT zone_id, zone_name, borough FROM {ctx.hive_db}.taxi_zone"
        )
        zone_dim = zone_dim.dropna(subset=["zone_id"])
        zone_dim["zone_id"] = zone_dim["zone_id"].astype(int)
    except Exception:
        zone_dim = None

    st.subheader("Filters")
    with st.container():
        c1, c2, c3 = st.columns([1, 1, 2])
        with c1:
            date_limit = st.slider("Recent dates", min_value=7, max_value=90, value=30, step=1)
        with c2:
            borough = st.selectbox("Borough", options=["(all)"] + boroughs, index=0)
        with c3:
            dates = all_dates[:date_limit]
            selected_date = st.selectbox("period_date", options=dates, index=0) if dates else None

    with st.container():
        c4, c5 = st.columns([1, 3])
        with c4:
            zone_limit = st.slider("Zones to offer", min_value=10, max_value=300, value=120, step=10)

        zone_ids: list[int] = []
        zone_label_by_id: dict[int, str] = {}
        if zone_dim is not None:
            zd = zone_dim.copy()
            if borough != "(all)":
                zd = zd[zd["borough"].astype(str) == borough]
            zd = zd.sort_values("zone_id").head(zone_limit)
            zone_ids = zd["zone_id"].tolist()
            for _, r in zd.iterrows():
                zid = int(r["zone_id"])
                zn = str(r.get("zone_name", "") or "").strip()
                zb = str(r.get("borough", "") or "").strip()
                label = str(zid)
                if zn and zb:
                    label = f"{zid} — {zn} ({zb})"
                elif zn:
                    label = f"{zid} — {zn}"
                zone_label_by_id[zid] = label

        def _zone_format(zid: int) -> str:
            return zone_label_by_id.get(int(zid), str(int(zid)))

        with c5:
            selected_zones = st.multiselect("Zone", options=zone_ids, default=[], format_func=_zone_format)

    st.divider()

    where: list[str] = ["1=1"]
    if selected_date:
        where.append(f"CAST(period_date AS STRING) = '{selected_date}'")
    if borough != "(all)":
        borough_esc = borough.replace("'", "''")
        where.append(f"borough = '{borough_esc}'")
    if selected_zones:
        in_list = ",".join(str(int(z)) for z in selected_zones)
        where.append(f"CAST(zone_id AS INT) IN ({in_list})")

    where_sql = " AND ".join(where)

    try:
        summary = cached_read_sql(
            f"""
            SELECT
              COUNT(1) AS n,
              SUM(CAST(trip_count AS BIGINT)) AS total_trips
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
    k2.metric("Total trips", f"{int(summary['total_trips'] or 0):,}")
    k3.metric("period_date", selected_date or "N/A")

    st.subheader("Chart")
    try:
        hourly = cached_read_sql(
            f"""
            SELECT hour_slot, SUM(CAST(trip_count AS BIGINT)) AS trip_count
            FROM {fqn}
            WHERE {where_sql}
            GROUP BY hour_slot
            ORDER BY hour_slot
            """
        )
        fig = px.bar(hourly, x="hour_slot", y="trip_count", labels={"hour_slot": "hour", "trip_count": "trips"})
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
