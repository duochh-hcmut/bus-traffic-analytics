from __future__ import annotations

from typing import Optional

import streamlit as st

from apps.web_demo.hive_jdbc import read_sql
from apps.web_demo.ui_common import (
    configure_demo_page,
    get_context,
    render_exception,
    render_project_header,
)


REQ_TITLE = "System Config"
REQ_SUBTITLE = "Check Spark/Hive metastore connectivity and runtime configuration."


def _system_config_health(jdbc, hive_db: str) -> tuple[bool, Optional[Exception], dict]:
    info: dict[str, object] = {}
    try:
        info["hive_jdbc_url"] = jdbc.jdbc_url
        info["hive_jdbc_user"] = jdbc.user
        info["hive_jdbc_driver"] = jdbc.driver_class
        info["hive_jdbc_jar"] = jdbc.jar_path

        dbs_df = read_sql("SHOW DATABASES")
        dbs = dbs_df.iloc[:, 0].astype(str).tolist() if len(dbs_df.columns) > 0 else []
        info["databases_count"] = len(dbs)
        info["databases_sample"] = dbs[:10]

        tables_df = read_sql(f"SHOW TABLES IN {hive_db}")
        # Hive 2.x: typically columns include `tab_name` (and `is_temporary`)
        tab_col = "tab_name" if "tab_name" in tables_df.columns else tables_df.columns[0]
        tables = tables_df[tab_col].astype(str).tolist()
        info["tables_count"] = len(tables)
        info["tables_sample"] = tables[:15]
        return True, None, info
    except Exception as e:
        return False, e, info


def main() -> None:
    configure_demo_page()
    render_project_header()
    st.title(REQ_TITLE)
    st.caption(REQ_SUBTITLE)

    ctx = get_context()

    ok, err, info = _system_config_health(ctx.jdbc, ctx.hive_db)
    cols = st.columns(2)
    if ok:
        cols[0].success("Connected")
    else:
        cols[0].error("Disconnected")
    cols[1].metric("DB", ctx.hive_db)

    st.subheader("Hive JDBC")
    st.write(
        {
            "hive_jdbc_url": info.get("hive_jdbc_url"),
            "hive_jdbc_user": info.get("hive_jdbc_user"),
            "hive_jdbc_driver": info.get("hive_jdbc_driver"),
            "hive_jdbc_jar": info.get("hive_jdbc_jar"),
        }
    )

    st.subheader("Runtime")
    st.write(
        {
            "note": "BR pages query data via embedded PySpark (Hive metastore + HDFS). "
            "This page uses HiveServer2 JDBC only for SHOW DATABASES / SHOW TABLES.",
        }
    )

    st.subheader("Metastore visibility")
    st.write(
        {
            "databases_count": info.get("databases_count"),
            "databases_sample": info.get("databases_sample"),
            "tables_in_db_count": info.get("tables_count"),
            "tables_in_db_sample": info.get("tables_sample"),
        }
    )

    if err is not None:
        st.subheader("Error detail")
        render_exception(err)

    st.divider()
    st.caption(
        "Health checks use `SHOW DATABASES` and `SHOW TABLES` against HiveServer2. "
        "If you see hostname errors for `hiveserver`, run this app via the Docker Compose `web-demo` service."
    )


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        st.error("Page render failed (SQL/runtime error).")
        render_exception(e)

