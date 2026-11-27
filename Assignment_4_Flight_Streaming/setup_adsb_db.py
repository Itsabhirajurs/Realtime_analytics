
"""Initialize AeroPulse ADS-B storage and dashboard views.

This script only creates ADS-B objects.
It does not modify flight or weather tables.
"""

import psycopg2
from config import POSTGRES_CONFIG


DDL = """
CREATE TABLE IF NOT EXISTS aeropulse_adsb_events (
    event_id TEXT PRIMARY KEY,

    icao24 VARCHAR(6) NOT NULL,
    callsign VARCHAR(30),
    registration VARCHAR(20),
    aircraft_type VARCHAR(20),

    airport_iata VARCHAR(8) NOT NULL,
    airport_icao VARCHAR(8) NOT NULL,

    batch_id TEXT NOT NULL,
    source TEXT NOT NULL DEFAULT 'adsb.lol',

    fetched_at TIMESTAMPTZ NOT NULL,
    position_observed_at TIMESTAMPTZ,

    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,

    altitude_baro_ft DOUBLE PRECISION,
    altitude_geom_ft DOUBLE PRECISION,
    ground_speed_kt DOUBLE PRECISION,
    track_deg DOUBLE PRECISION,
    baro_rate_fpm DOUBLE PRECISION,

    position_age_seconds DOUBLE PRECISION,
    position_is_fresh BOOLEAN NOT NULL DEFAULT FALSE,
    has_position BOOLEAN NOT NULL DEFAULT FALSE,
    is_on_ground BOOLEAN NOT NULL DEFAULT FALSE,

    squawk VARCHAR(10),
    category VARCHAR(10),
    emergency VARCHAR(30),

    raw_payload JSONB NOT NULL,

    kafka_topic TEXT,
    kafka_partition INTEGER,
    kafka_offset BIGINT,

    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE (kafka_topic, kafka_partition, kafka_offset),

    CHECK (
        (latitude IS NULL AND longitude IS NULL)
        OR
        (
            latitude BETWEEN -90 AND 90
            AND longitude BETWEEN -180 AND 180
        )
    )
);


CREATE INDEX IF NOT EXISTS idx_adsb_events_icao_time
ON aeropulse_adsb_events (icao24, position_observed_at DESC);

CREATE INDEX IF NOT EXISTS idx_adsb_events_batch
ON aeropulse_adsb_events (batch_id);

CREATE INDEX IF NOT EXISTS idx_adsb_events_fetched
ON aeropulse_adsb_events (fetched_at DESC);


CREATE TABLE IF NOT EXISTS aeropulse_adsb_current_state (
    icao24 VARCHAR(6) PRIMARY KEY,

    callsign VARCHAR(30),
    registration VARCHAR(20),
    aircraft_type VARCHAR(20),

    airport_iata VARCHAR(8),
    airport_icao VARCHAR(8),

    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,

    altitude_baro_ft DOUBLE PRECISION,
    altitude_geom_ft DOUBLE PRECISION,
    ground_speed_kt DOUBLE PRECISION,
    track_deg DOUBLE PRECISION,
    baro_rate_fpm DOUBLE PRECISION,

    position_observed_at TIMESTAMPTZ,
    position_age_seconds DOUBLE PRECISION,

    is_on_ground BOOLEAN NOT NULL DEFAULT FALSE,

    squawk VARCHAR(10),
    category VARCHAR(10),
    emergency VARCHAR(30),

    last_message_at TIMESTAMPTZ NOT NULL,
    last_event_id TEXT REFERENCES aeropulse_adsb_events(event_id),

    raw_payload JSONB NOT NULL,

    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CHECK (
        (latitude IS NULL AND longitude IS NULL)
        OR
        (
            latitude BETWEEN -90 AND 90
            AND longitude BETWEEN -180 AND 180
        )
    )
);


CREATE INDEX IF NOT EXISTS idx_adsb_current_callsign
ON aeropulse_adsb_current_state (callsign);

CREATE INDEX IF NOT EXISTS idx_adsb_current_position
ON aeropulse_adsb_current_state (latitude, longitude);


CREATE TABLE IF NOT EXISTS aeropulse_adsb_ingestion_errors (
    id BIGSERIAL PRIMARY KEY,

    kafka_topic TEXT,
    kafka_partition INTEGER,
    kafka_offset BIGINT,

    error_message TEXT NOT NULL,
    raw_message TEXT,

    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    UNIQUE (kafka_topic, kafka_partition, kafka_offset)
);


-- Latest known fleet state, including position freshness.
CREATE OR REPLACE VIEW vw_aeropulse_adsb_latest_positions AS
SELECT
    icao24,
    callsign,
    registration,
    aircraft_type,

    airport_iata,
    airport_icao,

    latitude,
    longitude,

    altitude_baro_ft,
    altitude_geom_ft,
    ground_speed_kt,
    track_deg,
    baro_rate_fpm,

    position_observed_at,

    EXTRACT(
        EPOCH FROM (NOW() - position_observed_at)
    ) AS live_position_age_seconds,

    (
        position_observed_at >= NOW() - INTERVAL '120 seconds'
    ) AS position_is_fresh,

    is_on_ground,
    squawk,
    category,
    emergency,

    last_message_at,
    updated_at

FROM aeropulse_adsb_current_state
WHERE latitude IS NOT NULL
  AND longitude IS NOT NULL;


-- Only fresh aircraft positions for the operational map.
CREATE OR REPLACE VIEW vw_aeropulse_adsb_live_map AS
SELECT *
FROM vw_aeropulse_adsb_latest_positions
WHERE position_is_fresh = TRUE;


-- Fleet summary for dashboard KPI cards.
CREATE OR REPLACE VIEW vw_aeropulse_adsb_fleet_summary AS
SELECT
    COUNT(*) AS aircraft_with_known_position,

    COUNT(*) FILTER (
        WHERE position_is_fresh
    ) AS fresh_aircraft_positions,

    COUNT(*) FILTER (
        WHERE NOT is_on_ground
    ) AS airborne_aircraft,

    COUNT(*) FILTER (
        WHERE is_on_ground
    ) AS ground_aircraft,

    COUNT(*) FILTER (
        WHERE callsign IS NOT NULL
    ) AS aircraft_with_callsign

FROM vw_aeropulse_adsb_latest_positions;
"""


def main():
    print("Connecting to AeroPulse PostgreSQL...")

    conn = psycopg2.connect(**POSTGRES_CONFIG)

    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(DDL)

        print("SUCCESS: ADS-B event table ready.")
        print("SUCCESS: ADS-B current-state table ready.")
        print("SUCCESS: ADS-B ingestion error table ready.")
        print("SUCCESS: Three ADS-B dashboard views ready.")
        print("Existing flight and weather tables were not modified.")

    finally:
        conn.close()


if __name__ == "__main__":
    main()
