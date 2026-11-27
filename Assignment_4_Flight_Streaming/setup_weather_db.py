
"""Initialize AeroPulse weather tables and dashboard views.

Additive only: does not change or delete any existing flight tables.
"""

import psycopg2
from config import POSTGRES_CONFIG


DDL = """
CREATE TABLE IF NOT EXISTS aeropulse_weather_events (
    event_id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    source TEXT NOT NULL,
    airport_iata VARCHAR(8) NOT NULL,
    airport_icao VARCHAR(8) NOT NULL,
    fetched_at TIMESTAMPTZ NOT NULL,
    source_timestamp TEXT,
    payload JSONB NOT NULL,
    kafka_topic TEXT,
    kafka_partition INTEGER,
    kafka_offset BIGINT,
    ingested_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (kafka_topic, kafka_partition, kafka_offset)
);

CREATE INDEX IF NOT EXISTS idx_weather_events_type_time
ON aeropulse_weather_events (event_type, fetched_at DESC);


CREATE TABLE IF NOT EXISTS aeropulse_weather_metar (
    event_id TEXT PRIMARY KEY
        REFERENCES aeropulse_weather_events(event_id),
    airport_icao VARCHAR(8) NOT NULL,
    observation_time TIMESTAMPTZ,
    report_time TIMESTAMPTZ,
    temperature_c NUMERIC(6,2),
    dewpoint_c NUMERIC(6,2),
    wind_direction_deg INTEGER,
    wind_speed_kt NUMERIC(7,2),
    visibility_raw TEXT,
    altimeter_hpa NUMERIC(8,2),
    flight_category VARCHAR(12),
    sky_condition TEXT,
    raw_metar TEXT,
    raw_payload JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_weather_metar_time
ON aeropulse_weather_metar (observation_time DESC);


CREATE TABLE IF NOT EXISTS aeropulse_weather_taf (
    event_id TEXT PRIMARY KEY
        REFERENCES aeropulse_weather_events(event_id),
    airport_icao VARCHAR(8) NOT NULL,
    issue_time TIMESTAMPTZ,
    valid_time_from TIMESTAMPTZ,
    valid_time_to TIMESTAMPTZ,
    raw_taf TEXT,
    forecast_periods INTEGER DEFAULT 0,
    raw_payload JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_weather_taf_issue
ON aeropulse_weather_taf (issue_time DESC);


CREATE TABLE IF NOT EXISTS aeropulse_weather_taf_periods (
    id BIGSERIAL PRIMARY KEY,
    event_id TEXT NOT NULL
        REFERENCES aeropulse_weather_taf(event_id)
        ON DELETE CASCADE,
    period_index INTEGER NOT NULL,
    valid_from TIMESTAMPTZ,
    valid_to TIMESTAMPTZ,
    change_indicator TEXT,
    probability_pct NUMERIC(5,2),
    wind_direction_deg INTEGER,
    wind_speed_kt NUMERIC(7,2),
    wind_gust_kt NUMERIC(7,2),
    visibility_sm NUMERIC(8,3),
    weather_code TEXT,
    cloud_layers JSONB DEFAULT '[]'::jsonb,
    raw_period JSONB NOT NULL,
    UNIQUE (event_id, period_index)
);


CREATE TABLE IF NOT EXISTS aeropulse_weather_model_snapshots (
    event_id TEXT PRIMARY KEY
        REFERENCES aeropulse_weather_events(event_id),
    airport_icao VARCHAR(8) NOT NULL,
    model_time TIMESTAMPTZ,
    model_timezone TEXT,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    temperature_c NUMERIC(6,2),
    relative_humidity_pct NUMERIC(6,2),
    apparent_temperature_c NUMERIC(6,2),
    precipitation_mm NUMERIC(8,3),
    weather_code INTEGER,
    cloud_cover_pct NUMERIC(6,2),
    pressure_msl_hpa NUMERIC(8,2),
    wind_speed_kmh NUMERIC(8,2),
    wind_direction_deg NUMERIC(7,2),
    wind_gust_kmh NUMERIC(8,2),
    raw_payload JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_weather_model_time
ON aeropulse_weather_model_snapshots (model_time DESC);


CREATE TABLE IF NOT EXISTS aeropulse_weather_hourly_forecasts (
    id BIGSERIAL PRIMARY KEY,
    event_id TEXT NOT NULL
        REFERENCES aeropulse_weather_model_snapshots(event_id)
        ON DELETE CASCADE,
    forecast_time TIMESTAMPTZ NOT NULL,
    temperature_c NUMERIC(6,2),
    relative_humidity_pct NUMERIC(6,2),
    precipitation_prob_pct NUMERIC(6,2),
    precipitation_mm NUMERIC(8,3),
    visibility_m NUMERIC(10,2),
    cloud_cover_pct NUMERIC(6,2),
    wind_speed_kmh NUMERIC(8,2),
    wind_direction_deg NUMERIC(7,2),
    wind_gust_kmh NUMERIC(8,2),
    weather_code INTEGER,
    raw_values JSONB DEFAULT '{}'::jsonb,
    UNIQUE (event_id, forecast_time)
);

CREATE INDEX IF NOT EXISTS idx_weather_hourly_time
ON aeropulse_weather_hourly_forecasts (forecast_time);


CREATE TABLE IF NOT EXISTS aeropulse_weather_ingestion_errors (
    id BIGSERIAL PRIMARY KEY,
    kafka_topic TEXT,
    kafka_partition INTEGER,
    kafka_offset BIGINT,
    error_message TEXT NOT NULL,
    raw_message TEXT,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (kafka_topic, kafka_partition, kafka_offset)
);


-- Latest actual airport observation
CREATE OR REPLACE VIEW vw_aeropulse_weather_latest_metar AS
SELECT *
FROM aeropulse_weather_metar
ORDER BY observation_time DESC NULLS LAST
LIMIT 1;


-- Latest model-based current conditions
CREATE OR REPLACE VIEW vw_aeropulse_weather_latest_model AS
SELECT *
FROM aeropulse_weather_model_snapshots
ORDER BY model_time DESC NULLS LAST
LIMIT 1;


-- Hourly forecasts from the newest model snapshot
CREATE OR REPLACE VIEW vw_aeropulse_weather_latest_hourly AS
SELECT h.*
FROM aeropulse_weather_hourly_forecasts h
WHERE h.event_id = (
    SELECT event_id
    FROM aeropulse_weather_model_snapshots
    ORDER BY model_time DESC NULLS LAST
    LIMIT 1
)
ORDER BY h.forecast_time;


-- Forecast periods from the latest issued TAF
CREATE OR REPLACE VIEW vw_aeropulse_weather_latest_taf_periods AS
SELECT
    f.airport_icao,
    f.issue_time,
    f.valid_time_from,
    f.valid_time_to,
    f.raw_taf,
    p.period_index,
    p.valid_from,
    p.valid_to,
    p.change_indicator,
    p.probability_pct,
    p.wind_direction_deg,
    p.wind_speed_kt,
    p.wind_gust_kt,
    p.visibility_sm,
    p.weather_code,
    p.cloud_layers
FROM aeropulse_weather_taf f
JOIN aeropulse_weather_taf_periods p
  ON p.event_id = f.event_id
WHERE f.event_id = (
    SELECT event_id
    FROM aeropulse_weather_taf
    ORDER BY issue_time DESC NULLS LAST
    LIMIT 1
)
ORDER BY p.valid_from, p.period_index;
"""


def main():
    print("Connecting to AeroPulse PostgreSQL...")

    conn = psycopg2.connect(**POSTGRES_CONFIG)

    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(DDL)

        print("SUCCESS: AeroPulse weather tables are ready.")
        print("SUCCESS: Weather dashboard views are ready.")
        print("Existing flight tables were not modified.")

    finally:
        conn.close()


if __name__ == "__main__":
    main()
