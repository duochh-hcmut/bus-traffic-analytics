# bus-traffic-analytics

Big Data (CO5173) — Distributed Real-Time HCMC Bus Telemetry Tracking Pipeline & Analytics (`data/archive`, `bus_db`).

## Business requirements

| BR | Requirement | Type | Key Output (`bus_db`) |
| -- | ----------- | ---- | --------------------- |
| BR1 | Route Ping Density Heatmap | Batch | `bus_db.demand_heatmap` (& `demand_heatmap_mr_rdd`) |
| BR2 | Route Operational Efficiency | Batch | `bus_db.route_operations` |
| BR3 | Route Velocity & Performance Stats | Batch | `bus_db.route_stats` |
| BR4 | Real-time Telemetry Anomaly Monitoring | Stream | `bus_db.bus_event` |
| BR5 | Real-time Bus Bunching / Headway | Stream | `bus_db.route_headway` |
| BR6 | Real-time Fleet Utilization | Stream | `bus_db.fleet_status` |

## Dataset (`data/archive`)

```text
data/archive/
├── sample.json                  # ~71 MB multi-line JSON array of MsgType_BusWayPoint events
├── vehicle_route_mapping.csv    # vehicle -> route_id, route_no lookup (1,547 rows / 967 vehicles)
├── part1/                       # sub_raw_*.json multi-line JSON arrays (~22 GB)
└── part2/                       # sub_raw_*.json multi-line JSON arrays (~12 GB)
```

## Quick start

All `.sh` scripts are configured for both **Git Bash on Windows** (setting `MSYS_NO_PATHCONV=1` / `MSYS2_ARG_CONV_EXCL="*"` automatically) and **macOS Bash** (including Bash 3.2, BSD tools, and Apple Silicon `linux/amd64` emulation in `docker-compose.yml`).

Run the batch pipeline (use `--sample-only` for a fast demo using `sample.json`):

```sh
bash run_batch.sh --sample-only
```

Or run the full dataset in `data/archive`:

```sh
bash run_batch.sh
```

Start real-time streaming + Kafka replay (from `data/archive/sample.json`):

```sh
bash run_stream.sh all
bash run_stream.sh sim on
```

Web demo UI: `http://localhost:8501`

## Cluster & manual commands

```sh
# Start / check / stop cluster
docker compose up -d
docker compose ps
docker compose down

# Upload raw archive data to HDFS
bash apps/ingest/01_upload_raw_to_hdfs.sh ./data/archive --sample-only

# Initialize / reset bus_db schema
bash ddl/init_schema.sh
bash ddl/clear_test_data.sh          # keeps /bus/raw
bash ddl/clear_test_data.sh --wipe-raw

# End-to-end Week 2 ingest + clean + DQ test
bash apps/ingest/03_e2e_test.sh

# Smoke checks for BR1..BR6
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark/apps/quality/all_br_smoke_check.py
```

## Handover Report

See [handover-report.md](handover-report.md) for Hive 2.3.2 + Spark 4.0.2 compatibility rules, HDFS layout, and operational notes.
