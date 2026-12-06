# Handover Report — Transportation: Distributed Real-Time Bus Tracking Pipeline & Analytics (CO5173)

**Stack:** Docker (HDFS Namenode/Datanode, Hive **2.3.2** Metastore + HiveServer2, Postgres metastore DB, **Spark 4.0.2**, Redpanda Kafka).

---

## 1. Pipeline Overview (`data/archive` → `bus_db`)

| Step | Component | Description |
| ---- | --------- | ----------- |
| Upload | `apps/ingest/01_upload_raw_to_hdfs.sh` | Upload `data/archive` JSON arrays to `hdfs:///bus/raw/waypoints/` and `vehicle_route_mapping.csv` to `hdfs:///bus/raw/mappings/` |
| Schema | `ddl/init_schema.sh` → `create_tables.hql` + `create_views.hql` | Create `bus_db`, EXTERNAL Parquet/CSV tables, and Hive views |
| Ingest | `apps/ingest/02_ingest.py` | Read multi-line JSON arrays (`multiLine=true`) & mapping CSV in Spark, write `bus_db.vehicle_route` and `bus_db.bus_waypoint`, run `MSCK REPAIR` |
| Denorm | `apps/ingest/02b_denormalize.py` | Read `v_bus_waypoint_full` → staging `/bus/staging` (partitioned by `year`, `month`) |
| Clean | `apps/batch/00_data_cleaning.py` | Deduplicate, filter HCMC bounds, impute missing `speed_kmh` via Haversine, write `/bus/cleaned` (`bus_db.bus_waypoint_cleaned`) |
| DQ | `apps/quality/data_validation.py` | Schema/null/range/referential checks + append `bus_db.dq_summary` |
| EDA | `apps/quality/eda.py` | Summary stats & distributions written to `/bus/eda` |
| Batch BRs | `apps/batch/br1_*.py`, `br2_*.py`, `br3_*.py` | `demand_heatmap`, `demand_heatmap_mr_rdd`, `route_operations`, `route_stats` |
| Streaming | `apps/simulator/kafka_replay.py` + `apps/streaming/*.py` | Replay `data/archive/sample.json` to Kafka (`bus.br4.waypoints`, `bus.br5.headway`, `bus.br6.fleet_status`) → `bus_event`, `route_headway`, `fleet_status` |

**Reset test data:** `bash ddl/clear_test_data.sh` (keeps `/bus/raw` by default; pass `--wipe-raw` to delete raw data too).

---

## 2. HDFS Layout

| Path | Contents |
| ---- | -------- |
| `/bus/raw/waypoints/` | Multi-line JSON arrays from `data/archive` (read via Spark only; not a Hive table) |
| `/bus/raw/mappings/vehicle_route_mapping.csv` | Raw CSV lookup (`bus_db.vehicle_route_mapping`) |
| `/bus/core/{vehicle_route,waypoint}/` | Ingested Parquet core tables |
| `/bus/staging/` | Output of `02b_denormalize.py` |
| `/bus/cleaned/` | Output of `00_data_cleaning.py` |
| `/bus/batch/{demand_heatmap,demand_heatmap_mr_rdd,route_operations,route_stats}/` | Batch BR1–BR3 outputs |
| `/bus/stream/{bus_event,route_headway,fleet_status}/` | Streaming BR4–BR6 outputs |
| `/bus/checkpoints/{br4,br5,br6}/` | Structured Streaming checkpoints |
| `/bus/dq/summary/` | DQ metrics (`bus_db.dq_summary`) |
| `/bus/eda/` | EDA Parquet summaries |

---

## 3. Hive 2.3 ↔ Spark 4.0.2 Compatibility Decisions

1. **Timestamps (`BIGINT` microseconds):** Raw `msgBusWayPoint.datetime` is Unix epoch seconds; ingest converts to Unix epoch **microseconds** (`BIGINT`). Views (`v_bus_waypoint_full`, `v_bus_waypoint_cleaned`) convert to `TIMESTAMP` via `CAST(FROM_UNIXTIME(CAST(CAST(col AS BIGINT) / 1000000 AS BIGINT)) AS TIMESTAMP)` (avoiding `div()` which Hive 2.3 rejects inside views).
2. **Boolean flags (`INT` 0/1):** Raw JSON flags (`ignition`, `aircon`, `working`, `door_up`, `door_down`) and analytical/streaming flags (`is_valid_hcmc`, `anomaly_flag`, `bunching_flag`) are stored as `INT` in Parquet to prevent Hive 2 `ParquetDecodingException`.
3. **Numeric metrics (`DOUBLE`):** Avoid `DECIMAL` in Parquet tables for Hive 2 compatibility.
4. **Raw JSON arrays:** `data/archive/*.json` are pretty-printed multi-line JSON arrays, so Spark reads them with `.option("multiLine", "true")` instead of registering a Hive `TEXTFILE` + `JsonSerDe` table.
