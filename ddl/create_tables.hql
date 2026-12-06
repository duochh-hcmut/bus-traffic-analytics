-- =============================================================================
-- DDL: bus_db — Full schema for HCMC Bus GPS Telemetry & Traffic Analytics
-- Dataset: ./data/archive (sample.json, part1/*.json, part2/*.json,
--          vehicle_route_mapping.csv)
--
-- Layers:
--   Raw JSON    : hdfs:///bus/raw/waypoints/ — multi-line JSON arrays, read via
--                 Spark (multiLine=true), NOT Hive 2 TEXTFILE/JsonSerDe
--   Raw CSV     : hdfs:///bus/raw/mappings/vehicle_route_mapping.csv
--   Core Input  : vehicle_route, bus_waypoint
--   Cleaned     : bus_waypoint_cleaned (denormalized, post-cleaning)
--   Batch Output: demand_heatmap, demand_heatmap_mr_rdd, route_operations, route_stats
--   Stream Out  : bus_event, route_headway, fleet_status
--   Internal    : dq_summary
--
-- Hive 2.3 + Spark 4.0.2 compatibility rules:
--   - Parquet timestamps are stored as BIGINT = Unix epoch *microseconds*
--     (Spark TIMESTAMP_MICROS). Use views (v_bus_waypoint_full, ...) for
--     TIMESTAMP columns in Beeline/DBeaver.
--   - Raw JSON `msgBusWayPoint.datetime` is Unix epoch *seconds* (e.g. 1742712445);
--     Spark ingest converts seconds -> microseconds (BIGINT * 1,000,000 or
--     TIMESTAMP) when writing Parquet.
--   - Raw JSON boolean flags (ignition, aircon, working, door_up, door_down)
--     and cleaning/streaming flags are stored as INT (0/1/NULL) in Parquet
--     because Hive 2.3 Parquet SerDe can fail on Spark Parquet BOOLEAN.
--   - Numeric metrics use DOUBLE (not DECIMAL) to avoid ParquetDecodingException.
--
-- Full wipe + recreate:  bash ddl/clear_test_data.sh
--
-- How to run:
--   bash ddl/init_schema.sh
-- or manually:
--   docker exec -it hiveserver beeline -u jdbc:hive2://localhost:10000 \
--     -e "CREATE DATABASE IF NOT EXISTS bus_db;"
--   docker exec -it hiveserver beeline -u jdbc:hive2://localhost:10000 \
--     -f /opt/ddl/create_tables.hql
-- =============================================================================

-- ─────────────────────────────────────────────────────────────────────────────
-- 0. Raw Bus Waypoint JSON Arrays — NOT a Hive table (intentionally)
--
--    Path  : hdfs://namenode:9000/bus/raw/waypoints/
--    Source: data/archive/sample.json, part1/sub_raw_*.json, part2/sub_raw_*.json
--
--    Why: All JSON files in data/archive are pretty-printed multi-line JSON
--    arrays (`[ { "msgType": "MsgType_BusWayPoint", "msgBusWayPoint": {...} }, ... ]`),
--    not newline-delimited JSON (NDJSON). Hive 2.3 TEXTFILE + JsonSerDe reads
--    line-by-line and fails to parse multi-line JSON arrays.
--
--    Ingest via Spark instead:
--      spark.read.option("multiLine", "true").json("hdfs://namenode:9000/bus/raw/waypoints")
-- ─────────────────────────────────────────────────────────────────────────────

-- ─────────────────────────────────────────────────────────────────────────────
-- CORE INPUT LAYER
-- ─────────────────────────────────────────────────────────────────────────────

-- 1. VEHICLE_ROUTE_MAPPING — Raw CSV Lookup (directly queryable in Hive)
--    Sourced from data/archive/vehicle_route_mapping.csv
--    Columns: vehicle,route_id,route_no (1,547 rows; 967 unique vehicles,
--    including outbound/inbound route pairs such as 163D / 163V).
CREATE EXTERNAL TABLE IF NOT EXISTS bus_db.vehicle_route_mapping (
    vehicle  STRING,
    route_id INT,
    route_no STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION 'hdfs://namenode:9000/bus/raw/mappings/'
TBLPROPERTIES ("skip.header.line.count"="1");

-- 2. VEHICLE_ROUTE — Core Parquet Dimension Table (written by Spark ingest)
--    Normalized/deduplicated Parquet copy of vehicle_route_mapping.csv.
CREATE EXTERNAL TABLE IF NOT EXISTS bus_db.vehicle_route (
    vehicle  STRING,
    route_id INT,
    route_no STRING
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/bus/core/vehicle_route/'
TBLPROPERTIES ("parquet.compression"="SNAPPY");

-- 3. BUS_WAYPOINT — Standardized Core Fact Table
--    One record per MsgType_BusWayPoint event flattened from msgBusWayPoint.
--    All optional JSON fields (driver, speed, heading, ignition, aircon,
--    working, door_up, door_down) are preserved as nullable columns.
CREATE EXTERNAL TABLE IF NOT EXISTS bus_db.bus_waypoint (
    waypoint_id    BIGINT,
    msg_type       STRING,
    vehicle        STRING,
    driver         STRING,
    ping_timestamp BIGINT,   -- Unix epoch microseconds (raw datetime * 1,000,000)
    longitude      DOUBLE,   -- msgBusWayPoint.x
    latitude       DOUBLE,   -- msgBusWayPoint.y
    speed          DOUBLE,   -- msgBusWayPoint.speed (nullable)
    heading        DOUBLE,   -- msgBusWayPoint.heading (nullable)
    ignition       INT,      -- 0/1/NULL from msgBusWayPoint.ignition
    aircon         INT,      -- 0/1/NULL from msgBusWayPoint.aircon
    working        INT,      -- 0/1/NULL from msgBusWayPoint.working
    door_up        INT,      -- 0/1/NULL from msgBusWayPoint.door_up
    door_down      INT       -- 0/1/NULL from msgBusWayPoint.door_down
)
PARTITIONED BY (event_date STRING)   -- YYYY-MM-DD derived from ping_timestamp
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/bus/core/waypoint/'
TBLPROPERTIES ("parquet.compression"="SNAPPY");

MSCK REPAIR TABLE bus_db.bus_waypoint;

-- 4. BUS_WAYPOINT_CLEANED — Cleaned & Denormalized Staging/Cleaned Layer
--    Joined with vehicle_route and filtered/cleaned (GPS bounds, speed, nulls).
CREATE EXTERNAL TABLE IF NOT EXISTS bus_db.bus_waypoint_cleaned (
    waypoint_id    BIGINT,
    vehicle        STRING,
    route_id       INT,
    route_no       STRING,
    driver         STRING,
    ping_timestamp BIGINT,   -- Unix epoch microseconds
    longitude      DOUBLE,
    latitude       DOUBLE,
    speed_kmh      DOUBLE,
    heading        DOUBLE,
    ignition       INT,
    aircon         INT,
    working        INT,
    door_up        INT,
    door_down      INT,
    is_valid_hcmc  INT       -- 0/1 flag (INT for Hive 2 Parquet compatibility)
)
PARTITIONED BY (year INT, month INT)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/bus/cleaned/'
TBLPROPERTIES ("parquet.compression"="SNAPPY");

MSCK REPAIR TABLE bus_db.bus_waypoint_cleaned;

-- ─────────────────────────────────────────────────────────────────────────────
-- BATCH OUTPUT LAYER
-- ─────────────────────────────────────────────────────────────────────────────

-- 5. DEMAND_HEATMAP — BR1: Route Ping Density Analysis (DataFrame mart)
CREATE EXTERNAL TABLE IF NOT EXISTS bus_db.demand_heatmap (
    heatmap_id     BIGINT,
    route_id       INT,
    route_no       STRING,
    hour_slot      INT,
    ping_count     INT,
    unique_buses   INT,
    demand_density DOUBLE
)
PARTITIONED BY (period_date STRING)   -- YYYY-MM-DD
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/bus/batch/demand_heatmap/'
TBLPROPERTIES ("parquet.compression"="SNAPPY");

-- 6. DEMAND_HEATMAP_MR_RDD — BR1: MapReduce-style RDD benchmark output
CREATE EXTERNAL TABLE IF NOT EXISTS bus_db.demand_heatmap_mr_rdd (
    heatmap_id     BIGINT,
    route_id       INT,
    route_no       STRING,
    hour_slot      INT,
    ping_count     INT,
    unique_buses   INT,
    demand_density DOUBLE
)
PARTITIONED BY (period_date STRING)   -- YYYY-MM-DD
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/bus/batch/demand_heatmap_mr_rdd/'
TBLPROPERTIES ("parquet.compression"="SNAPPY");

-- 7. ROUTE_OPERATIONS — BR2: Route Operational Efficiency & Service Analytics
CREATE EXTERNAL TABLE IF NOT EXISTS bus_db.route_operations (
    ops_id            BIGINT,
    route_id          INT,
    route_no          STRING,
    total_pings       INT,
    active_buses      INT,
    active_drivers    INT,
    avg_speed_kmh     DOUBLE,
    ignition_on_pct   DOUBLE,
    aircon_on_pct     DOUBLE,
    door_events       INT,
    total_distance_km DOUBLE
)
PARTITIONED BY (period_date STRING)   -- YYYY-MM-DD
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/bus/batch/route_operations/'
TBLPROPERTIES ("parquet.compression"="SNAPPY");

-- 8. ROUTE_STATS — BR3: Velocity & Route Performance Metrics
CREATE EXTERNAL TABLE IF NOT EXISTS bus_db.route_stats (
    stats_id      BIGINT,
    route_id      INT,
    route_no      STRING,
    time_slot     STRING,
    avg_speed_kmh DOUBLE,
    max_speed_kmh DOUBLE,
    active_buses  INT,
    total_pings   INT,
    door_events   INT
)
PARTITIONED BY (period_date STRING)   -- YYYY-MM-DD
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/bus/batch/route_stats/'
TBLPROPERTIES ("parquet.compression"="SNAPPY");

-- ─────────────────────────────────────────────────────────────────────────────
-- STREAMING OUTPUT LAYER (Spark Structured Streaming)
-- All streaming tables are append-only; flags use INT (0/1) for Hive 2 safety.
-- ─────────────────────────────────────────────────────────────────────────────

-- 8. BUS_EVENT — BR4: Real-time Telemetry Anomaly Monitoring
--    Flags: speeding, prolonged_idle, out_of_bounds, door_anomaly
CREATE EXTERNAL TABLE IF NOT EXISTS bus_db.bus_event (
    event_id         BIGINT,
    vehicle          STRING,
    route_id         INT,
    route_no         STRING,
    event_type       STRING,
    event_timestamp  BIGINT,   -- Unix epoch microseconds
    speed_kmh        DOUBLE,
    longitude        DOUBLE,
    latitude         DOUBLE,
    anomaly_flag     INT,      -- 0/1
    alert_type       STRING,
    severity         STRING,
    stream_watermark BIGINT    -- Unix epoch microseconds
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/bus/stream/bus_event/'
TBLPROPERTIES ("parquet.compression"="SNAPPY");

-- 9. ROUTE_HEADWAY — BR5: Real-time Bus Bunching / Headway Monitoring
CREATE EXTERNAL TABLE IF NOT EXISTS bus_db.route_headway (
    headway_id       BIGINT,
    route_id         INT,
    route_no         STRING,
    window_start     BIGINT,   -- Unix epoch microseconds
    window_end       BIGINT,   -- Unix epoch microseconds
    active_buses     INT,
    avg_speed_kmh    DOUBLE,
    avg_headway_min  DOUBLE,
    bunching_flag    INT       -- 0/1
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/bus/stream/route_headway/'
TBLPROPERTIES ("parquet.compression"="SNAPPY");

-- 10. FLEET_STATUS — BR6: Real-time Fleet Utilization Dashboard
CREATE EXTERNAL TABLE IF NOT EXISTS bus_db.fleet_status (
    fleet_id     BIGINT,
    route_id     INT,
    route_no     STRING,
    window_start BIGINT,       -- Unix epoch microseconds
    window_end   BIGINT,       -- Unix epoch microseconds
    active_count INT,
    idle_count   INT,
    total_buses  INT,
    active_pct   DOUBLE,
    idle_pct     DOUBLE
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/bus/stream/fleet_status/'
TBLPROPERTIES ("parquet.compression"="SNAPPY");

-- ─────────────────────────────────────────────────────────────────────────────
-- INTERNAL / DATA QUALITY
-- ─────────────────────────────────────────────────────────────────────────────

-- 11. DQ_SUMMARY — Data quality metrics written by PipelineMetrics.persist()
CREATE EXTERNAL TABLE IF NOT EXISTS bus_db.dq_summary (
    run_id        STRING,
    run_timestamp BIGINT,      -- Unix epoch microseconds
    table_name    STRING,
    metric        STRING,
    value         DOUBLE
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:9000/bus/dq/summary/'
TBLPROPERTIES ("parquet.compression"="SNAPPY");
