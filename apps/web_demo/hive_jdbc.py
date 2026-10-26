from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable

import pandas as pd


@dataclass(frozen=True)
class HiveJdbcConfig:
    jdbc_url: str
    user: str
    password: str
    driver_class: str
    jar_path: str

    @staticmethod
    def from_env() -> "HiveJdbcConfig":
        jdbc_url = os.getenv("HIVE_JDBC_URL", "jdbc:hive2://hiveserver:10000/default")
        # In the bde2020 images, services commonly run as root. Using `hive` here triggers
        # Hadoop proxy-user checks ("root is not allowed to impersonate hive") unless
        # proxyusers are configured *and* HS2 is set up for that mode.
        #
        # For this course/demo stack, default JDBC user is `root` (simple auth).
        user = os.getenv("HIVE_JDBC_USER", "root")
        password = os.getenv("HIVE_JDBC_PASSWORD", "")
        driver_class = os.getenv("HIVE_JDBC_DRIVER", "org.apache.hive.jdbc.HiveDriver")
        jar_path = os.getenv(
            "HIVE_JDBC_JAR",
            "/opt/spark/jars/hive-jdbc-standalone.jar",
        )
        return HiveJdbcConfig(
            jdbc_url=jdbc_url,
            user=user,
            password=password,
            driver_class=driver_class,
            jar_path=jar_path,
        )


def _assert_jar_exists(jar_path: str) -> None:
    p = Path(jar_path)
    if not p.is_file():
        raise FileNotFoundError(
            "Hive JDBC jar not found.\n"
            f"Expected: {jar_path}\n"
            "Rebuild the web-demo image so Dockerfile downloads hive-jdbc standalone jar."
        )


def connect(cfg: HiveJdbcConfig):
    import jaydebeapi  # type: ignore[import-not-found]

    _assert_jar_exists(cfg.jar_path)
    return jaydebeapi.connect(
        cfg.driver_class,
        cfg.jdbc_url,
        [cfg.user, cfg.password],
        cfg.jar_path,
    )


def read_sql(sql: str, *, params: Iterable[Any] | None = None) -> pd.DataFrame:
    cfg = HiveJdbcConfig.from_env()
    _assert_jar_exists(cfg.jar_path)

    conn = connect(cfg)
    try:
        return pd.read_sql(sql, conn, params=list(params) if params is not None else None)
    finally:
        try:
            conn.close()
        except Exception:  # noqa: BLE001
            pass
