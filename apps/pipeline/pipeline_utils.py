"""
Week 2 - Task 7 (Member B)
Core pipeline framework utilities.
All Spark jobs import from this module to ensure consistent:
  - SparkSession creation with Hive support
  - Logging / step tracking
  - Standard read / write helpers
  - Simple metric collection for monitoring
"""

from __future__ import annotations

import calendar
import time
import uuid
from datetime import datetime
from decimal import Decimal
from typing import Any, List, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType


# ── SparkSession factory ──────────────────────────────────────────────────────

def get_spark(app_name: str, extra_conf: Optional[dict] = None) -> SparkSession:
    """
    Return a SparkSession configured for Hive and HDFS.
    `extra_conf` is a dict of spark config key→value overrides.
    """
    builder = (
        SparkSession.builder
        .appName(app_name)
        .enableHiveSupport()
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.adaptive.enabled", "true")
    )
    if extra_conf:
        for k, v in extra_conf.items():
            builder = builder.config(k, v)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ── Logging helpers ───────────────────────────────────────────────────────────

_RUN_START: float = time.time()
_RUN_ID: str = str(uuid.uuid4())[:8]


def log_step(message: str) -> None:
    elapsed = time.time() - _RUN_START
    ts = datetime.utcnow().strftime("%H:%M:%S")
    print(f"[{ts} +{elapsed:5.1f}s] {message}")


def get_run_id() -> str:
    return _RUN_ID


# ── Read helpers ──────────────────────────────────────────────────────────────

def read_parquet(spark: SparkSession, path: str) -> DataFrame:
    log_step(f"Reading Parquet: {path}")
    df = spark.read.parquet(path)
    log_step(f"  -> {df.count():,} rows, {len(df.columns)} cols")
    return df


def read_hive_table(spark: SparkSession, db: str, table: str,
                    year: Optional[int] = None,
                    month: Optional[int] = None) -> DataFrame:
    """Read from a Hive table with optional partition pruning."""
    fqn = f"{db}.{table}"
    log_step(f"Reading Hive table: {fqn} (year={year}, month={month})")
    df = spark.table(fqn)
    if year is not None:
        df = df.filter(df.year == year)
    if month is not None:
        df = df.filter(df.month == month)
    return df


# ── Write helpers ─────────────────────────────────────────────────────────────

def write_parquet(df: DataFrame, path: str,
                  mode: str = "overwrite",
                  partition_by: Optional[List[str]] = None) -> None:
    log_step(f"Writing Parquet ({mode}): {path}")
    writer = df.write.mode(mode).option("compression", "snappy")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.parquet(path)
    log_step(f"  -> Write complete.")


def write_hive_table(df: DataFrame, db: str, table: str,
                     mode: str = "overwrite",
                     partition_by: Optional[List[str]] = None) -> None:
    """
    Write into a table already defined in the Hive metastore (e.g. EXTERNAL from DDL).

    Do **not** use ``format('parquet').saveAsTable`` for these — Spark registers them as
    ``HiveFileFormat``; ``ParquetDataSourceV2`` append fails with AnalysisException.
    ``insertInto`` delegates to the table's native storage format.
    """
    fqn = f"{db}.{table}"
    log_step(f"Writing to Hive table: {fqn} ({mode})")
    if partition_by:
        writer = df.write.mode(mode).format("parquet").partitionBy(*partition_by)
        writer.saveAsTable(fqn)
        log_step(f"  -> Done.")
        return

    # Column order must match the metastore table (non-partition cols first, then parts).
    df.write.mode(mode).insertInto(fqn)
    log_step(f"  -> Done.")


# ── Metric collection ─────────────────────────────────────────────────────────

class PipelineMetrics:
    """Lightweight metric bag – print or persist to bus_db.dq_summary."""

    def __init__(self, run_id: Optional[str] = None, table_name: str = "unknown"):
        self.run_id = run_id or get_run_id()
        self.table_name = table_name
        self._metrics: dict[str, float] = {}

    @staticmethod
    def _to_float(value: Any) -> float:
        """Normalize Spark/Python numerics so createDataFrame never mixes Long/Decimal."""
        if value is None:
            return float("nan")
        if isinstance(value, Decimal):
            return float(value)
        return float(value)

    def record(self, name: str, value: Any) -> None:
        fv = self._to_float(value)
        self._metrics[name] = fv
        log_step(f"  metric [{name}] = {value}")

    def record_count(self, label: str, df: DataFrame) -> int:
        n = df.count()
        self.record(label, n)
        return n

    def print_summary(self) -> None:
        print(f"\n  === Metrics for run_id={self.run_id} table={self.table_name} ===")
        for k, v in self._metrics.items():
            print(f"  {k:<40} {v:>15,.2f}")

    def persist(self, spark: SparkSession, db: str = "bus_db") -> None:
        """Append metric rows to bus_db.dq_summary."""
        now = datetime.utcnow()
        # Match ddl/create_tables.hql: run_timestamp is BIGINT (Unix epoch microseconds).
        run_ts_us = calendar.timegm(now.timetuple()) * 1_000_000 + now.microsecond
        schema = StructType(
            [
                StructField("run_id", StringType(), True),
                StructField("run_timestamp", LongType(), True),
                StructField("table_name", StringType(), True),
                StructField("metric", StringType(), True),
                StructField("value", DoubleType(), True),
            ]
        )
        rows = [
            (
                self.run_id,
                run_ts_us,
                self.table_name,
                k,
                self._to_float(v),
            )
            for k, v in self._metrics.items()
        ]
        df = spark.createDataFrame(rows, schema=schema)
        write_hive_table(df, db, "dq_summary", mode="append")
