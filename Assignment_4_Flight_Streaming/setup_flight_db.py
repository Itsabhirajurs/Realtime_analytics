"""Create the AeroPulse PostgreSQL schema and dashboard views."""

import logging

import psycopg2

from config import POSTGRES_CONFIG, validate_postgres_config


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger("aeropulse.database")


DDL_STATEMENTS = [

    # -------------------------------------------------------------
    # 1. IMMUTABLE FLIGHT EVENT HISTORY
    # -------------------------------------------------------------

    """
    CREATE TABLE IF NOT EXISTS aeropulse_flight_events (

        event_id TEXT PRIMARY KEY,
        flight_identity TEXT NOT NULL,
        flight_key TEXT,

        source TEXT NOT NULL,
        data_mode TEXT NOT NULL,

        is_cache_replay BOOLEAN NOT NULL DEFAULT FALSE,
        is_fresh_api_snapshot BOOLEAN NOT NULL DEFAULT FALSE,

        source_snapshot_at TIMESTAMPTZ,
        source_observed_at TIMESTAMPTZ,
        ingested_at TIMESTAMPTZ,

        flight_iata TEXT,
        flight_number TEXT,
        flight_icao TEXT,

        airline_name TEXT,
        airline_iata TEXT,
        airline_icao TEXT,

        flight_status TEXT,

        dep_airport TEXT,
        dep_iata TEXT,

        arr_airport TEXT,
        arr_iata TEXT,

        dep_delay INTEGER,
        arr_delay INTEGER,

        delay_status TEXT,
        delay_data_quality TEXT,

        latitude DOUBLE PRECISION,
        longitude DOUBLE PRECISION,

        altitude_m DOUBLE PRECISION,
        speed_kmh DOUBLE PRECISION,
        vertical_rate_source_units DOUBLE PRECISION,
        heading_degrees DOUBLE PRECISION,

        is_ground BOOLEAN,

        icao24 TEXT,
        registration TEXT,
        aircraft_type TEXT,

        flight_date DATE,

        has_position BOOLEAN,
        source_observation_time_known BOOLEAN,

        dep_terminal TEXT,
        dep_gate TEXT,
        dep_scheduled TIMESTAMPTZ,
        dep_estimated TIMESTAMPTZ,
        dep_actual TIMESTAMPTZ,
        dep_actual_runway TIMESTAMPTZ,

        arr_terminal TEXT,
        arr_gate TEXT,
        arr_baggage TEXT,
        arr_scheduled TIMESTAMPTZ,
        arr_estimated TIMESTAMPTZ,
        arr_actual TIMESTAMPTZ,
        arr_actual_runway TIMESTAMPTZ,

        flight_phase TEXT,
        telemetry_quality TEXT,
        telemetry_anomaly TEXT,

        is_blr_route BOOLEAN,

        quality_flags TEXT[] NOT NULL DEFAULT ARRAY[]::TEXT[],

        processed_at TIMESTAMPTZ,

        kafka_topic TEXT NOT NULL,
        kafka_partition INTEGER NOT NULL,
        kafka_offset BIGINT NOT NULL,

        raw_event JSONB NOT NULL,

        first_ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

        CONSTRAINT uq_aeropulse_kafka_position
            UNIQUE (kafka_topic, kafka_partition, kafka_offset)
    );
    """,

    # -------------------------------------------------------------
    # 2. INDEXES FOR DASHBOARD QUERIES
    # -------------------------------------------------------------

    """
    CREATE INDEX IF NOT EXISTS idx_aeropulse_event_observed
    ON aeropulse_flight_events (source_observed_at DESC);
    """,

    """
    CREATE INDEX IF NOT EXISTS idx_aeropulse_event_route
    ON aeropulse_flight_events (dep_iata, arr_iata);
    """,

    """
    CREATE INDEX IF NOT EXISTS idx_aeropulse_event_delay
    ON aeropulse_flight_events (delay_status);
    """,

    """
    CREATE INDEX IF NOT EXISTS idx_aeropulse_event_phase
    ON aeropulse_flight_events (flight_phase);
    """,

    """
    CREATE INDEX IF NOT EXISTS idx_aeropulse_event_mode
    ON aeropulse_flight_events (data_mode);
    """,

    """
    CREATE INDEX IF NOT EXISTS idx_aeropulse_event_blr
    ON aeropulse_flight_events (is_blr_route);
    """,

    # -------------------------------------------------------------
    # 3. LATEST STATE PER FLIGHT IDENTITY
    # -------------------------------------------------------------

    """
    CREATE TABLE IF NOT EXISTS aeropulse_flight_current_state (

        flight_identity TEXT PRIMARY KEY,

        event_id TEXT NOT NULL REFERENCES aeropulse_flight_events(event_id),
        flight_key TEXT,

        flight_iata TEXT,
        airline_name TEXT,

        dep_iata TEXT,
        arr_iata TEXT,

        flight_status TEXT,

        dep_delay INTEGER,
        arr_delay INTEGER,

        delay_status TEXT,
        delay_data_quality TEXT,

        latitude DOUBLE PRECISION,
        longitude DOUBLE PRECISION,

        altitude_m DOUBLE PRECISION,
        speed_kmh DOUBLE PRECISION,
        heading_degrees DOUBLE PRECISION,

        is_ground BOOLEAN,

        flight_phase TEXT,
        telemetry_quality TEXT,
        telemetry_anomaly TEXT,

        dep_terminal TEXT,
        dep_gate TEXT,
        dep_scheduled TIMESTAMPTZ,
        dep_estimated TIMESTAMPTZ,
        dep_actual TIMESTAMPTZ,

        arr_terminal TEXT,
        arr_gate TEXT,
        arr_baggage TEXT,
        arr_scheduled TIMESTAMPTZ,
        arr_estimated TIMESTAMPTZ,
        arr_actual TIMESTAMPTZ,

        source_observed_at TIMESTAMPTZ NOT NULL,

        data_mode TEXT,
        is_cache_replay BOOLEAN NOT NULL DEFAULT FALSE,
        is_fresh_api_snapshot BOOLEAN NOT NULL DEFAULT FALSE,

        state_updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
    """,

    # -------------------------------------------------------------
    # 4. DEDUPLICATED ALERTS
    # -------------------------------------------------------------

    """
    CREATE TABLE IF NOT EXISTS aeropulse_flight_alerts (

        alert_id BIGSERIAL PRIMARY KEY,

        event_id TEXT NOT NULL
            REFERENCES aeropulse_flight_events(event_id),

        flight_identity TEXT NOT NULL,
        flight_iata TEXT,
        airline_name TEXT,

        alert_type TEXT NOT NULL,
        severity TEXT NOT NULL,
        alert_message TEXT NOT NULL,

        source_observed_at TIMESTAMPTZ,
        detected_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

        CONSTRAINT uq_aeropulse_event_alert
            UNIQUE (event_id, alert_type)
    );
    """,

    """
    CREATE INDEX IF NOT EXISTS idx_aeropulse_alert_detected
    ON aeropulse_flight_alerts (detected_at DESC);
    """,

    """
    CREATE INDEX IF NOT EXISTS idx_aeropulse_alert_severity
    ON aeropulse_flight_alerts (severity);
    """,

    # -------------------------------------------------------------
    # 5. INVALID MESSAGE / DEAD-LETTER RECORDS
    # -------------------------------------------------------------

    """
    CREATE TABLE IF NOT EXISTS aeropulse_ingestion_errors (

        error_id BIGSERIAL PRIMARY KEY,

        kafka_topic TEXT NOT NULL,
        kafka_partition INTEGER NOT NULL,
        kafka_offset BIGINT NOT NULL,

        kafka_key TEXT,

        raw_payload TEXT,

        error_type TEXT NOT NULL,
        error_message TEXT NOT NULL,

        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

        CONSTRAINT uq_aeropulse_ingestion_position
            UNIQUE (kafka_topic, kafka_partition, kafka_offset)
    );
    """,

    # -------------------------------------------------------------
    # 6. PUBLIC FLIGHT BOARD VIEW
    # -------------------------------------------------------------

    """
    CREATE OR REPLACE VIEW vw_aeropulse_public_flight_board AS

    SELECT

        event_id,
        flight_identity,

        flight_iata,
        airline_name,

        dep_iata,
        arr_iata,

        flight_status,

        dep_scheduled,
        dep_estimated,
        dep_actual,

        arr_scheduled,
        arr_estimated,
        arr_actual,

        dep_terminal,
        dep_gate,

        arr_terminal,
        arr_gate,
        arr_baggage,

        dep_delay,
        arr_delay,

        delay_status,

        is_blr_route,

        data_mode,
        is_cache_replay,

        source_observed_at,
        processed_at

    FROM aeropulse_flight_events;
    """,

    # -------------------------------------------------------------
    # 7. OPERATIONAL FLIGHT VIEW
    # -------------------------------------------------------------

    """
    CREATE OR REPLACE VIEW vw_aeropulse_operational_flights AS

    SELECT *

    FROM aeropulse_flight_current_state;
    """,

    # -------------------------------------------------------------
    # 8. OPERATIONAL AGGREGATION VIEW
    # -------------------------------------------------------------

    """
    CREATE OR REPLACE VIEW vw_aeropulse_operational_summary AS

    SELECT

        data_mode,

        COALESCE(is_blr_route, FALSE) AS is_blr_route,

        delay_status,
        flight_phase,
        telemetry_quality,

        COUNT(*) AS event_count,

        COUNT(DISTINCT flight_identity) AS unique_flights,

        COUNT(*) FILTER (
            WHERE has_position = TRUE
        ) AS positioned_flights,

        COUNT(*) FILTER (
            WHERE delay_status = 'HIGH_DELAY'
        ) AS high_delay_events

    FROM aeropulse_flight_events

    GROUP BY
        data_mode,
        COALESCE(is_blr_route, FALSE),
        delay_status,
        flight_phase,
        telemetry_quality;
    """,

    # -------------------------------------------------------------
    # 9. ALERT DASHBOARD VIEW
    # -------------------------------------------------------------

    """
    CREATE OR REPLACE VIEW vw_aeropulse_alerts AS

    SELECT

        alert_id,
        event_id,

        flight_identity,
        flight_iata,
        airline_name,

        alert_type,
        severity,
        alert_message,

        source_observed_at,
        detected_at

    FROM aeropulse_flight_alerts;
    """,
]


def main() -> None:
    """Initialize the AeroPulse database objects."""

    validate_postgres_config()

    logger.info("Connecting to PostgreSQL...")

    connection = psycopg2.connect(**POSTGRES_CONFIG)

    try:
        with connection:
            with connection.cursor() as cursor:

                for index, statement in enumerate(
                    DDL_STATEMENTS,
                    start=1,
                ):
                    cursor.execute(statement)
                    logger.info(
                        "Database operation %d/%d completed.",
                        index,
                        len(DDL_STATEMENTS),
                    )

        logger.info("=" * 65)
        logger.info("AEROPULSE DATABASE INITIALIZATION COMPLETE")
        logger.info("=" * 65)

    finally:
        connection.close()


if __name__ == "__main__":
    main()