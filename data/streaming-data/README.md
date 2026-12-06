# Streaming replay data (Kafka simulator)

By default, the `simulator` service in `docker-compose.yml` reads HCMC Bus GPS telemetry directly from `./data/archive`:

- `RAW_DATA_PATH=/data/archive/sample.json`
- `MAPPING_CSV_PATH=/data/archive/vehicle_route_mapping.csv`

No extra file copy into `data/streaming-data/` is required for the default setup. You may still place custom JSON or Parquet files here and override `RAW_DATA_PATH` if needed.
