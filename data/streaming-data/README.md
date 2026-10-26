# Streaming replay data (Kafka simulator)

The `simulator` service reads **one** Yellow Taxi Parquet file from this folder (see `docker-compose.yml`: `RAW_PARQUET_PATH=/data/streaming-data/yellow_tripdata_2025-12.parquet`).

## Expected file

- **Filename:** `yellow_tripdata_2025-12.parquet`  
- **Source:** [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) (Yellow taxi, Parquet).

If TLC has not published `2025-12` yet, download any available month and **rename** the Parquet to `yellow_tripdata_2025-12.parquet` here so the default compose path works, or override `RAW_PARQUET_PATH` in your environment.

Parquet files in this directory are **git-ignored** (large binaries).
