-- =============================================================================
-- Views for taxi_db — Run after create_tables.hql
--
-- Base tables store Spark Parquet instants as BIGINT (Unix epoch microseconds).
-- Views convert to TIMESTAMP via FROM_UNIXTIME(seconds); use / + CAST (Hive 2.3 has no div() in views).
-- CAST(t.trip_distance AS DOUBLE) avoids FLOAT drift vs Parquet DOUBLE.
-- =============================================================================

-- ── v_trip_full ───────────────────────────────────────────────────────────────
-- Denormalized view joining TRIP + FARE + PAYMENT + TAXI_ZONE (pickup & dropoff).
CREATE OR REPLACE VIEW taxi_db.v_trip_full AS
SELECT
    t.trip_id,
    t.vendor_id,
    CAST(
        FROM_UNIXTIME(CAST(CAST(t.pickup_datetime AS BIGINT) / 1000000 AS BIGINT))
        AS TIMESTAMP
    ) AS pickup_datetime,
    CAST(
        FROM_UNIXTIME(CAST(CAST(t.dropoff_datetime AS BIGINT) / 1000000 AS BIGINT))
        AS TIMESTAMP
    ) AS dropoff_datetime,
    t.pickup_date,
    t.passenger_count,
    CAST(t.trip_distance AS DOUBLE) AS trip_distance,
    t.rate_code_id,
    t.store_and_fwd_flag,
    t.pickup_zone_id,
    pz.borough      AS pickup_borough,
    pz.zone_name    AS pickup_zone_name,
    pz.service_zone AS pickup_service_zone,
    t.dropoff_zone_id,
    dz.borough      AS dropoff_borough,
    dz.zone_name    AS dropoff_zone_name,
    dz.service_zone AS dropoff_service_zone,
    f.base_fare,
    f.extra_charges,
    f.mta_tax,
    f.improvement_surcharge,
    f.congestion_surcharge,
    f.airport_fee,
    f.cbd_congestion_fee,
    p.payment_type,
    p.tip_amount,
    p.tolls_amount,
    p.total_amount,
    HOUR(
        CAST(
            FROM_UNIXTIME(CAST(CAST(t.pickup_datetime AS BIGINT) / 1000000 AS BIGINT))
            AS TIMESTAMP
        )
    ) AS pickup_hour,
    DAYOFWEEK(
        CAST(
            FROM_UNIXTIME(CAST(CAST(t.pickup_datetime AS BIGINT) / 1000000 AS BIGINT))
            AS TIMESTAMP
        )
    ) AS pickup_dow,
    CAST(ROUND(
        (
            UNIX_TIMESTAMP(
                CAST(
                    FROM_UNIXTIME(CAST(CAST(t.dropoff_datetime AS BIGINT) / 1000000 AS BIGINT))
                    AS TIMESTAMP
                )
            )
            - UNIX_TIMESTAMP(
                CAST(
                    FROM_UNIXTIME(CAST(CAST(t.pickup_datetime AS BIGINT) / 1000000 AS BIGINT))
                    AS TIMESTAMP
                )
            )
        ) / 60.0,
        2
    ) AS DOUBLE) AS trip_duration_min
FROM taxi_db.trip t
LEFT JOIN taxi_db.taxi_zone pz ON t.pickup_zone_id  = pz.zone_id
LEFT JOIN taxi_db.taxi_zone dz ON t.dropoff_zone_id = dz.zone_id
LEFT JOIN taxi_db.fare      f  ON t.trip_id         = f.trip_id
LEFT JOIN taxi_db.payment   p  ON t.trip_id         = p.trip_id;

-- ── v_hourly_zone_demand ──────────────────────────────────────────────────────
CREATE OR REPLACE VIEW taxi_db.v_hourly_zone_demand AS
SELECT
    pickup_zone_id          AS zone_id,
    pickup_borough          AS borough,
    pickup_zone_name        AS zone_name,
    pickup_date,
    pickup_hour,
    COUNT(*)                AS trip_count,
    ROUND(AVG(total_amount), 2)  AS avg_total_fare
FROM taxi_db.v_trip_full
GROUP BY
    pickup_zone_id, pickup_borough, pickup_zone_name,
    pickup_date, pickup_hour;

-- ── v_zone_daily_revenue ──────────────────────────────────────────────────────
CREATE OR REPLACE VIEW taxi_db.v_zone_daily_revenue AS
SELECT
    pickup_zone_id          AS zone_id,
    pickup_borough          AS borough,
    pickup_date             AS period_date,
    COUNT(*)                AS total_trips,
    ROUND(SUM(total_amount), 2)                                    AS total_revenue,
    ROUND(AVG(base_fare), 2)                                       AS avg_fare,
    ROUND(AVG(CASE WHEN base_fare > 0 THEN tip_amount / base_fare ELSE 0 END), 4)
                                                                   AS avg_tip_rate,
    ROUND(AVG(trip_distance * 1.60934), 3)                         AS avg_distance_km,
    ROUND(SUM(total_amount) / NULLIF(SUM(trip_distance * 1.60934), 0), 2)
                                                                   AS revenue_per_km
FROM taxi_db.v_trip_full
GROUP BY pickup_zone_id, pickup_borough, pickup_date;

-- ── v_trips_cleaned ───────────────────────────────────────────────────────────
-- Same rows as trips_cleaned; TIMESTAMP columns for tools that query Hive only.
CREATE OR REPLACE VIEW taxi_db.v_trips_cleaned AS
SELECT
    trip_id,
    vendor_id,
    CAST(
        FROM_UNIXTIME(CAST(CAST(pickup_datetime AS BIGINT) / 1000000 AS BIGINT))
        AS TIMESTAMP
    ) AS pickup_datetime,
    CAST(
        FROM_UNIXTIME(CAST(CAST(dropoff_datetime AS BIGINT) / 1000000 AS BIGINT))
        AS TIMESTAMP
    ) AS dropoff_datetime,
    passenger_count,
    trip_distance,
    pickup_zone,
    dropoff_zone,
    fare_amount,
    tip_amount,
    total_amount,
    payment_type,
    trip_duration_min,
    is_cash,
    is_no_tip,
    year,
    month
FROM taxi_db.trips_cleaned;
