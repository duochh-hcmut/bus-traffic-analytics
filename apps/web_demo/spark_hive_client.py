from __future__ import annotations

import streamlit as st
from pyspark.sql import SparkSession

import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Optional


@dataclass(frozen=True)
class SparkHiveConfig:
    """
    Spark config for running a driver on host and reading Hive tables
    from the repo's Docker Compose stack.
    """

    app_name: str = "WebDemo-Streamlit"
    spark_master: str = "local[*]"
    hive_metastore_uris: str = "thrift://localhost:9083"
    spark_sql_warehouse_dir: str = "hdfs://localhost:9000/user/hive/warehouse"
    timezone: str = "UTC"
    spark_driver_host: Optional[str] = None
    spark_driver_bind_address: Optional[str] = None

    @staticmethod
    def from_env() -> "SparkHiveConfig":
        return SparkHiveConfig(
            app_name=os.getenv("WEB_DEMO_SPARK_APP_NAME", "WebDemo-Streamlit"),
            spark_master=os.getenv("SPARK_MASTER", "local[*]"),
            hive_metastore_uris=os.getenv("HIVE_METASTORE_URIS", "thrift://localhost:9083"),
            spark_sql_warehouse_dir=os.getenv(
                "SPARK_SQL_WAREHOUSE_DIR", "hdfs://localhost:9000/user/hive/warehouse"
            ),
            timezone=os.getenv("SPARK_TIMEZONE", "UTC"),
            spark_driver_host=os.getenv("SPARK_DRIVER_HOST") or None,
            spark_driver_bind_address=os.getenv("SPARK_DRIVER_BIND_ADDRESS") or None,
        )


@st.cache_resource(show_spinner=False)
def get_spark_cached(cfg: SparkHiveConfig) -> SparkSession:
    """
    Create and cache one SparkSession per Streamlit process.

    Why: Streamlit reruns the script frequently; creating a new SparkSession/JVM
    on each interaction is slow and can exhaust resources.
    """
    extra_conf = {
        "spark.master": cfg.spark_master,
        "spark.sql.session.timeZone": cfg.timezone,
        "spark.sql.catalogImplementation": "hive",
        "spark.sql.warehouse.dir": cfg.spark_sql_warehouse_dir,
        "spark.hadoop.hive.metastore.uris": cfg.hive_metastore_uris,
        # Web demo does not use Kafka; avoid inheriting `spark.jars.packages` from
        # spark-defaults.conf which would trigger Ivy downloads + extra memory use.
        "spark.jars.packages": "",
        # local[*] shares one JVM; large Hive reads + joins need headroom vs default ~1g.
        "spark.driver.memory": os.getenv("WEB_DEMO_SPARK_DRIVER_MEMORY", "3g"),
        "spark.driver.maxResultSize": os.getenv("WEB_DEMO_SPARK_MAX_RESULT_SIZE", "1g"),
        "spark.sql.shuffle.partitions": os.getenv("WEB_DEMO_SPARK_SHUFFLE_PARTITIONS", "32"),
    }

    # When running with a standalone Spark master (spark://...), executors must be able
    # to call back into the driver. Inside Docker Compose this typically requires
    # explicit driver host/bind settings.
    if cfg.spark_driver_host:
        extra_conf["spark.driver.host"] = cfg.spark_driver_host
    if cfg.spark_driver_bind_address:
        extra_conf["spark.driver.bindAddress"] = cfg.spark_driver_bind_address

    repo_root = Path(__file__).resolve().parents[2]
    if str(repo_root) not in sys.path:
        sys.path.insert(0, str(repo_root))

    # Import after sys.path bootstrap so `apps.*` resolves when running via Streamlit.
    from apps.pipeline.pipeline_utils import get_spark as get_spark_session  # noqa: PLC0415

    return get_spark_session(cfg.app_name, extra_conf=extra_conf)

def get_spark_safe(cfg: SparkHiveConfig) -> SparkSession:
    """
    Return a SparkSession suitable for Streamlit reruns.

    Streamlit caches the SparkSession, but the underlying JVM can die (OOM kill,
    container restart, driver crash). When that happens, Py4J calls fail with
    connection errors. This wrapper recreates the session automatically.
    """
    # pylint: disable=broad-exception-caught
    spark = get_spark_cached(cfg)

    try:
        # Minimal ping into the JVM; cheap and catches broken Py4J links.
        _ = spark.sparkContext.applicationId
        return spark
    except Exception:
        stop_spark(spark)
        # Clear cached SparkSession and recreate.
        try:
            st.cache_resource.clear()
        except Exception:
            pass
        return get_spark_cached(cfg)


def stop_spark(spark: Optional[SparkSession]) -> None:
    # pylint: disable=broad-exception-caught
    if spark is None:
        return
    try:
        spark.stop()
    except Exception:
        # JVM already dead, Py4J socket gone (ConnectionRefusedError), or session stopped.
        # Do not re-raise — get_spark_safe must recover via cache_resource.clear().
        pass

