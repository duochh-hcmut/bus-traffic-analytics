# bus-traffic-analytics

Data Engineering (CO5173) (IMP_HK252) [IM01] 7-Week Project Plan — Transportation: Ride-sharing & Traffic Analytics.
topic A: Distributed Real-Time Bus Tracking Pipeline

## Quick start

Run all:

```sh
export MSYS_NO_PATHCONV=1
export MSYS2_ARG_CONV_EXCL="*"
#bash ddl/init_schema.sh
./run_batch.sh
```

Start the cluster:

```sh
docker compose up -d
```

Check status:

```sh
docker compose ps
```

Open Spark shell (Hive support is configured via `conf/spark-defaults.conf` and `conf/hive-site.xml`):

```sh
docker exec -it spark-master /opt/spark/bin/spark-shell
# In shell: spark.sql("SHOW DATABASES").show(false)
```

Submit a Spark job (app path is under `/opt/spark/apps`):

```sh
docker exec spark-master spark-submit --master spark://spark-master:7077 /opt/spark/apps/batch/br1_demand_heatmap.py
```

Stop the cluster:

```sh
docker compose down
```

## Setup and troubleshooting

**See [docs/setup-and-troubleshooting.md](docs/setup-and-troubleshooting.md)** for:

- Required repo layout (`conf/`, `ddl/`, `apps/`)
- What often goes wrong (ARM platform, metastore vs HiveServer2, schema init, schematool options, HDFS timing) and how it was fixed
- What to pay attention to when setting up
- Post-setup: HDFS dirs, creating `taxi_db`, and DDL

Reference for Spark + Hive usage and BRs: [docs/spark-hive-guide.md](docs/spark-hive-guide.md).

**Handover / báo cáo tổng hợp:** [docs/handover-report.md](docs/handover-report.md)

---

## Week 2: Data Ingestion & Preparation

**Milestone:** Clean, validated data stored in Hive (Parquet/ORC)

### Folder structure added this week

```text
apps/
├── ingest/
│   ├── 01_upload_raw_to_hdfs.sh   # Member A – Task 1: upload CSVs to HDFS
│   ├── 02_csv_to_parquet.py       # Member A – Task 4: CSV → Parquet conversion
│   ├── 02b_denormalize.py         # Denormalize v_trip_full → staging for cleaning
│   └── 03_e2e_test.sh             # All       – Task 8: end-to-end integration test
├── batch/
│   └── 00_data_cleaning.py        # Member B – Task 3: null / dup / outlier removal
├── quality/
│   ├── data_validation.py         # Member C – Task 5: DQ checks + report
│   └── eda.py                     # Member C – Task 6: EDA distributions & stats
└── pipeline/
    └── pipeline_utils.py          # Member B – Task 7: shared framework (SparkSession, read/write, metrics)
ddl/
├── create_tables.hql              # Member A – Task 2: full Hive schema with partitioning
└── create_views.hql               # enriched view joining zone_reference
data/raw/                          # place downloaded NYC Taxi CSVs here (git-ignored)
data/streaming-data/               # Parquet for Kafka simulator (default: yellow_tripdata_2025-12.parquet; git-ignored)
```

**Kafka simulator:** by default, `docker-compose.yml` mounts `data/streaming-data` and sets `RAW_PARQUET_PATH` to `yellow_tripdata_2025-12.parquet`. Place that file as described in [`data/streaming-data/README.md`](data/streaming-data/README.md) before `docker compose up` the `simulator` service.

### Step-by-step execution

#### 0. Download data

Place these files inside `data/raw/` on your host:

```text
data/raw/
├── yellow_tripdata_2023-01.csv   ← download from https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
├── yellow_tripdata_2023-02.csv
├── ...
└── taxi_zone_lookup.csv          ← from the same TLC page (zone reference)
```
