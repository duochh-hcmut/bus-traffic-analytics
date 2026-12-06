-- =============================================================================
-- Views for bus_db — Run after create_tables.hql
--
-- Base Parquet tables store timestamps as BIGINT (Unix epoch microseconds).
-- Views convert to TIMESTAMP via FROM_UNIXTIME(seconds); use / + CAST
-- (Hive 2.3 cannot parse div() inside view definitions).
-- =============================================================================

-- ── v_bus_waypoint_full ──────────────────────────────────────────────────────
-- Denormalized view joining bus_waypoint + vehicle_route and converting
-- ping_timestamp (microseconds) into Hive TIMESTAMP + hour / day-of-week.
-- Note: vehicle_route_mapping.csv contains outbound/inbound route pairs for
-- some vehicles (e.g. 163D / 163V); ETL/cleaning should deduplicate or assign
-- route direction as needed before downstream aggregation.
CREATE OR REPLACE VIEW bus_db.v_bus_waypoint_full AS
SELECT
    w.waypoint_id,
    w.msg_type,
    w.vehicle,
    m.route_id,
    m.route_no,
    w.driver,
    CAST(
        FROM_UNIXTIME(CAST(CAST(w.ping_timestamp AS BIGINT) / 1000000 AS BIGINT))
        AS TIMESTAMP
    ) AS event_timestamp,
    w.event_date,
    CAST(w.longitude AS DOUBLE) AS longitude,
    CAST(w.latitude AS DOUBLE)  AS latitude,
    CAST(w.speed AS DOUBLE)     AS speed,
    CAST(w.heading AS DOUBLE)   AS heading,
    w.ignition,
    w.aircon,
    w.working,
    w.door_up,
    w.door_down,
    HOUR(
        CAST(
            FROM_UNIXTIME(CAST(CAST(w.ping_timestamp AS BIGINT) / 1000000 AS BIGINT))
            AS TIMESTAMP
        )
    ) AS event_hour,
    DAYOFWEEK(
        CAST(
            FROM_UNIXTIME(CAST(CAST(w.ping_timestamp AS BIGINT) / 1000000 AS BIGINT))
            AS TIMESTAMP
        )
    ) AS event_dow
FROM bus_db.bus_waypoint w
LEFT JOIN bus_db.vehicle_route m ON w.vehicle = m.vehicle;

-- ── v_hourly_route_density ───────────────────────────────────────────────────
-- Aggregates ping frequency, active fleet count, speed, and door events per route/hour.
CREATE OR REPLACE VIEW bus_db.v_hourly_route_density AS
SELECT
    route_id,
    route_no,
    event_date,
    event_hour,
    COUNT(*)                        AS total_pings,
    COUNT(DISTINCT vehicle)         AS active_vehicles,
    ROUND(AVG(speed), 2)            AS avg_speed_kmh,
    SUM(COALESCE(door_up, 0))       AS total_door_up_events,
    SUM(COALESCE(door_down, 0))     AS total_door_down_events
FROM bus_db.v_bus_waypoint_full
GROUP BY route_id, route_no, event_date, event_hour;

-- ── v_bus_waypoint_cleaned ───────────────────────────────────────────────────
-- Same rows as bus_waypoint_cleaned; TIMESTAMP column for Hive-only SQL tools.
CREATE OR REPLACE VIEW bus_db.v_bus_waypoint_cleaned AS
SELECT
    waypoint_id,
    vehicle,
    route_id,
    route_no,
    driver,
    CAST(
        FROM_UNIXTIME(CAST(CAST(ping_timestamp AS BIGINT) / 1000000 AS BIGINT))
        AS TIMESTAMP
    ) AS event_timestamp,
    longitude,
    latitude,
    speed_kmh,
    heading,
    ignition,
    aircon,
    working,
    door_up,
    door_down,
    is_valid_hcmc,
    year,
    month
FROM bus_db.bus_waypoint_cleaned;
