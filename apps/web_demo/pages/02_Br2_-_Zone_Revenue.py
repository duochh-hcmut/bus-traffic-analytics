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


REQ_TITLE = "Br2 - Zone Revenue"
REQ_SUBTITLE = "Daily revenue by pickup zone (date filter); top zones by revenue."


def main() -> None:
    configure_demo_page()
    render_project_header()
    st.title(REQ_TITLE)
    st.caption(REQ_SUBTITLE)

    ctx = get_context()
    fqn = f"{ctx.hive_db}.zone_revenue"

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
        c1, c2, c3 = st.columns([1, 1, 2])
        with c1:
            top_n = st.slider("Top zones", min_value=5, max_value=50, value=20, step=1)
        with c2:
            date_limit = st.slider("Recent dates", min_value=7, max_value=120, value=30, step=1)
        with c3:
            dates = all_dates[:date_limit]
            selected_date = st.selectbox("period_date", options=["(all)"] + dates, index=0) if dates else "(all)"

    st.divider()
    where = "1=1"
    if selected_date != "(all)":
        where = f"CAST(period_date AS STRING) = '{selected_date}'"

    try:
        summary = cached_read_sql(
            f"""
            SELECT
              COUNT(1) AS n,
              SUM(CAST(total_revenue AS DOUBLE)) AS total_revenue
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
    k2.metric("Total revenue", f"{float(summary['total_revenue'] or 0.0):,.2f}")
    k3.metric("period_date", selected_date)

    st.subheader("Chart")
    try:
        tz = f"{ctx.hive_db}.taxi_zone"
        top = cached_read_sql(
            f"""
            SELECT
              CAST(z.zone_id AS INT) AS zone_id,
              CONCAT(
                COALESCE(MAX(t.zone_name), CAST(z.zone_id AS STRING)),
                ' (',
                COALESCE(MAX(t.borough), '?'),
                ')'
              ) AS zone_label,
              SUM(CAST(z.total_revenue AS DOUBLE)) AS revenue
            FROM {fqn} z
            LEFT JOIN {tz} t ON z.zone_id = t.zone_id
            WHERE {where}
            GROUP BY z.zone_id
            ORDER BY revenue DESC
            LIMIT {int(top_n)}
            """
        )
        fig = px.bar(
            top,
            x="zone_label",
            y="revenue",
            labels={"zone_label": "zone", "revenue": "revenue"},
        )
        fig.update_layout(xaxis_tickangle=-45, height=480, margin=dict(b=140))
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
