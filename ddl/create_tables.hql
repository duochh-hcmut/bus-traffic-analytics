-- =============================================================================
-- DDL: taxi_db — Full schema for CO5173 Ride-sharing & Traffic Analytics
-- Based on: docs/database_schema.md
--
-- Layers:
--   Raw TLC Parquet: hdfs:///taxi/raw/trips/ — read only via Spark (02_ingest.py), not Hive 2
--   Core Input  : taxi_zone, trip, fare, payment
--   Cleaned     : trips_cleaned (denormalized, post-cleaning)
--   Batch Output: demand_heatmap, zone_revenue, route_stats
--   Stream Out  : trip_event, surge_zone, fleet_status
--   Internal    : dq_summary
--
-- Canonical types match Spark 4 Parquet (DOUBLE for distances / floats in cleaned layer).
-- Datetime columns exposed to Hive 2 are BIGINT = Unix epoch *microseconds* (Spark Parquet
-- TIMESTAMP_MICROS). Use views (v_trip_full, …) for real TIMESTAMP. Hive 2 TIMESTAMP + Spark
-- Parquet caused LongWritable vs TimestampWritable in Beeline/DBeaver.
-- Full wipe + recreate:  bash ddl/clear_test_data.sh  (required after changing column types)
--
-- How to run:
--   bash ddl/init_schema.sh
-- or manually:
--   docker exec -it hiveserver beeline -u jdbc:hive2://localhost:10000 \
--     -e "CREATE DATABASE IF NOT EXISTS taxi_db;"
--   docker exec -it hiveserver beeline -u jdbc:hive2://localhost:10000 \
--     -f /opt/ddl/create_tables.hql
-- =============================================================================

-- ─────────────────────────────────────────────────────────────────────────────
-- 0. Raw TLC Yellow Taxi Parquet — NOT a Hive table (intentionally)
--
--    Path: hdfs://namenode:9000/taxi/raw/trips/   (CSV zone lookup: .../taxi/raw/*.csv)
--    Ingest: apps/ingest/02_ingest.py uses spark.read.parquet(RAW_PATH).
--
--    Why: NYC / Spark-produced Parquet often has ColumnMetaData.codec unset (null). Hive 2.3’s
--    bundled Parquet thrift reader requires `codec` → Beeline/DBeaver fail with:
--    "Required field 'codec' was not present".
--    Fixing would mean rewriting all raw files through Spark or upgrading Hive — unnecessary
--    because the pipeline never reads raw via Hive.
--
--    To inspect raw in Spark: spark.read.parquet("hdfs://namenode:9000/taxi/raw/trips").show()
-- ─────────────────────────────────────────────────────────────────────────────

-- ─────────────────────────────────────────────────────────────────────────────
-- CORE INPUT LAYER
-- ─────────────────────────────────────────────────────────────────────────────

-- 1. TAXI_ZONE — Reference / Dimension Table
--    265 NYC taxi zones sourced from nyc_taxi_zone_reference.csv
CREATE EXTERNAL TABLE IF NOT EXISTS taxi_db.taxi_zone (
    zone_id      INT,
    borough      STRING,
    zone_name    STRING,
    service_zone STRING
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/taxi/core/taxi_zone/'
TBLPROPERTIES ("parquet.compression"="SNAPPY");

-- 2. TRIP — Central Fact Table
--    One record per completed taxi trip. Partitioned by pickup_date (date-level).
--    Loaded from NYC TLC Yellow Taxi Parquet files by 02_csv_to_parquet.py.
CREATE EXTERNAL TABLE IF NOT EXISTS taxi_db.trip (
    trip_id            BIGINT,
    vendor_id          INT,
    pickup_datetime    BIGINT,
    dropoff_datetime   BIGINT,
    pickup_zone_id     INT,
    dropoff_zone_id    INT,
    passenger_count    INT,
    trip_distance      DOUBLE,
    rate_code_id       INT,
    store_and_fwd_flag STRING
)
PARTITIONED BY (pickup_date STRING)   -- YYYY-MM-DD; derived from pickup_datetime
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/taxi/core/trip/'
TBLPROPERTIES ("parquet.compression"="SNAPPY");

MSCK REPAIR TABLE taxi_db.trip;

-- 3. FARE — Itemized Fare (1:1 with TRIP)
--    DOUBLE (not DECIMAL): Hive 2 Parquet serde + Spark decimal encoding → ParquetDecodingException.
CREATE EXTERNAL TABLE IF NOT EXISTS taxi_db.fare (
    fare_id               BIGINT,
    trip_id               BIGINT,
    base_fare             DOUBLE,
    extra_charges         DOUBLE,
    mta_tax               DOUBLE,
    improvement_surcharge DOUBLE,
    congestion_surcharge  DOUBLE,
    airport_fee           DOUBLE,
    cbd_congestion_fee    DOUBLE
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/taxi/core/fare/'
TBLPROPERTIES ("parquet.compression"="SNAPPY");

-- 4. PAYMENT — Payment Details (1:1 with TRIP)
--    DOUBLE: same Hive 2 + Parquet compatibility as fare.
CREATE EXTERNAL TABLE IF NOT EXISTS taxi_db.payment (
    payment_id   BIGINT,
    trip_id      BIGINT,
    payment_type INT,
    tip_amount   DOUBLE,
    tolls_amount DOUBLE,
    total_amount DOUBLE
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/taxi/core/payment/'
TBLPROPERTIES ("parquet.compression"="SNAPPY");

-- 5. TRIPS_CLEANED — Denormalized cleaned data (from 00_data_cleaning.py)
--    is_cash / is_no_tip as INT (0/1): Hive 2 often fails on Spark Parquet BOOLEAN.
CREATE EXTERNAL TABLE IF NOT EXISTS taxi_db.trips_cleaned (
    trip_id            BIGINT,
    vendor_id          INT,
    pickup_datetime    BIGINT,
    dropoff_datetime   BIGINT,
    passenger_count    INT,
    trip_distance      DOUBLE,
    pickup_zone        INT,
    dropoff_zone       INT,
    fare_amount        DOUBLE,
    tip_amount         DOUBLE,
    total_amount       DOUBLE,
    payment_type       INT,
    trip_duration_min  DOUBLE,
    is_cash            INT,
    is_no_tip          INT
)
PARTITIONED BY (year INT, month INT)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/taxi/cleaned/'
TBLPROPERTIES ("parquet.compression"="SNAPPY");

-- ─────────────────────────────────────────────────────────────────────────────
-- BATCH OUTPUT LAYER  (written by Spark batch jobs, weeks 3–4)
-- ─────────────────────────────────────────────────────────────────────────────

-- 5. DEMAND_HEATMAP — BR1: Demand Heatmap Analysis
--    Aggregated trip demand per zone per hour. Partitioned by period_date.
CREATE EXTERNAL TABLE IF NOT EXISTS taxi_db.demand_heatmap (
    heatmap_id     BIGINT,
    zone_id        INT,
    hour_slot      INT,
    trip_count     INT,
    demand_density DOUBLE,
    borough        STRING
)
PARTITIONED BY (period_date STRING)   -- YYYY-MM-DD
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/taxi/batch/demand_heatmap/'
TBLPROPERTIES ("parquet.compression"="SNAPPY");

-- 6. ZONE_REVENUE — BR2: Zone-based Revenue Analytics
--    Daily revenue and efficiency metrics per pickup zone. Partitioned by period_date.
CREATE EXTERNAL TABLE IF NOT EXISTS taxi_db.zone_revenue (
    revenue_id      BIGINT,
    zone_id         INT,
    total_revenue   DECIMAL(12,2),
    total_trips     INT,
    avg_fare        DECIMAL(8,2),
    avg_tip_rate    DOUBLE,
    avg_distance_km DOUBLE,
    revenue_per_km  DOUBLE
)
PARTITIONED BY (period_date STRING)   -- YYYY-MM-DD
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/taxi/batch/zone_revenue/'
TBLPROPERTIES ("parquet.compression"="SNAPPY");

-- 7. ROUTE_STATS — BR3: Route Optimization Preparation
--    Avg travel time & distance per origin-destination zone pair × time slot.
CREATE EXTERNAL TABLE IF NOT EXISTS taxi_db.route_stats (
    route_id         BIGINT,
    pickup_zone_id   INT,
    dropoff_zone_id  INT,
    time_slot        STRING,
    avg_duration_min DOUBLE,
    avg_distance_km  DOUBLE,
    trip_count       INT
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/taxi/batch/route_stats/'
TBLPROPERTIES ("parquet.compression"="SNAPPY");

-- ─────────────────────────────────────────────────────────────────────────────
-- STREAMING OUTPUT LAYER  (written by Spark Structured Streaming, weeks 4–5)
-- All streaming tables are append-only.
-- ─────────────────────────────────────────────────────────────────────────────

-- 8. TRIP_EVENT — BR4: Real-time Trip Monitoring
--    Individual trip events with anomaly detection flags (10-min watermark).
--    Flags: long_trip (>60 min) | idle (>20 min between trips in same zone)
CREATE EXTERNAL TABLE IF NOT EXISTS taxi_db.trip_event (
    event_id         BIGINT,
    trip_id          BIGINT,
    event_type       STRING,
    event_timestamp  BIGINT,
    anomaly_flag     BOOLEAN,
    alert_type       STRING,
    severity         STRING,
    stream_watermark BIGINT
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/taxi/stream/trip_event/'
TBLPROPERTIES ("parquet.compression"="SNAPPY");

-- 9. SURGE_ZONE — BR5: Dynamic Surge Pricing Trigger
--    Zone-level demand/supply ratio over 5-minute tumbling windows.
--    trigger_flag = TRUE when demand_supply_ratio > 1.5
CREATE EXTERNAL TABLE IF NOT EXISTS taxi_db.surge_zone (
    surge_id             BIGINT,
    zone_id              INT,
    window_start         BIGINT,
    window_end           BIGINT,
    demand_count         INT,
    supply_count         INT,
    demand_supply_ratio  DOUBLE,
    surge_multiplier     DOUBLE,
    trigger_flag         BOOLEAN
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/taxi/stream/surge_zone/'
TBLPROPERTIES ("parquet.compression"="SNAPPY");

-- 10. FLEET_STATUS — BR6: Fleet Utilization Dashboard
--     Per-zone fleet utilization over 1-minute sliding windows.
--     Derived from TRIP_STATUS_STREAM simulator (not from raw TLC data).
CREATE EXTERNAL TABLE IF NOT EXISTS taxi_db.fleet_status (
    fleet_id     BIGINT,
    zone_id      INT,
    window_start BIGINT,
    window_end   BIGINT,
    active_count INT,
    idle_count   INT,
    total_trips  INT,
    active_pct   DOUBLE,
    idle_pct     DOUBLE
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/taxi/stream/fleet_status/'
TBLPROPERTIES ("parquet.compression"="SNAPPY");

-- ─────────────────────────────────────────────────────────────────────────────
-- INTERNAL
-- ─────────────────────────────────────────────────────────────────────────────

-- dq_summary — Data quality metrics written by Member C's validation script
CREATE EXTERNAL TABLE IF NOT EXISTS taxi_db.dq_summary (
    run_id        STRING,
    run_timestamp BIGINT,
    table_name    STRING,
    metric        STRING,
    value         DOUBLE
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/taxi/dq/summary/'
TBLPROPERTIES ("parquet.compression"="SNAPPY");

-- =============================================================================
-- Legacy one-off (chỉ khi KHÔNG muốn DROP DATABASE — bảng cũ còn FLOAT trong metastore)
-- Bỏ comment và chạy thủ công trong beeline nếu gặp PARQUET_COLUMN_DATA_TYPE_MISMATCH:
--
-- ALTER TABLE taxi_db.trip CHANGE trip_distance trip_distance DOUBLE;
-- ALTER TABLE taxi_db.trips_cleaned CHANGE trip_distance trip_distance DOUBLE;
-- ALTER TABLE taxi_db.trips_cleaned CHANGE fare_amount fare_amount DOUBLE;
-- ALTER TABLE taxi_db.trips_cleaned CHANGE tip_amount tip_amount DOUBLE;
-- ALTER TABLE taxi_db.trips_cleaned CHANGE total_amount total_amount DOUBLE;
-- ALTER TABLE taxi_db.trips_cleaned CHANGE trip_duration_min trip_duration_min DOUBLE;
-- Sau đó chạy lại create_views.hql (CREATE OR REPLACE VIEW).
-- =============================================================================
