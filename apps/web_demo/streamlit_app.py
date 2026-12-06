from __future__ import annotations

import streamlit as st

from apps.web_demo.ui_common import configure_demo_page


def main() -> None:
    configure_demo_page()
    # Multipage entrypoint: automatically navigate to BR1.
    try:
        st.switch_page("pages/01_Br1_-_Demand_Heatmap.py")
    except Exception:
        st.markdown("#### HCMC Bus Telemetry & Traffic Analytics — Web Demo")
        st.caption("Open the first page to start.")
        st.page_link("pages/01_Br1_-_Demand_Heatmap.py", label="Go to Br1 - Route Ping Heatmap")


if __name__ == "__main__":
    main()

