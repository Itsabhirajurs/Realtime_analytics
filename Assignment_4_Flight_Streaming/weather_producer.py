
"""
AeroPulse Weather Producer
--------------------------
Collects:
1. Airport METAR observations
2. Airport TAF forecasts
3. Open-Meteo current conditions and hourly forecasts

Publishes each source response to Kafka topic: airport_weather

No API keys are required for these two weather services.
"""

from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timezone
from typing import Any

import requests
from kafka import KafkaProducer
from kafka.errors import KafkaError

import config


# ---------------------------------------------------------------------
# API ENDPOINTS
# ---------------------------------------------------------------------

METAR_URL = "https://aviationweather.gov/api/data/metar"
TAF_URL = "https://aviationweather.gov/api/data/taf"
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"

USER_AGENT = "AeroPulse-Academic-Flight-Analytics/1.0"


# ---------------------------------------------------------------------
# COMMON HELPERS
# ---------------------------------------------------------------------

def utc_now() -> str:
    """Return the current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).isoformat()


def make_event_id(
    event_type: str,
    source_time: Any,
    extra: Any = ""
) -> str:
    """
    Create a deterministic event ID.

    Repeated polling of the same report should produce the same ID.
    This helps the database avoid duplicate records.
    """
    return (
        f"{config.AIRPORT_ICAO}|"
        f"{event_type}|"
        f"{source_time}|"
        f"{extra}"
    )


# ---------------------------------------------------------------------
# PRODUCER INITIALIZATION
# ---------------------------------------------------------------------

def create_kafka_producer() -> KafkaProducer:
    """Initialize a reliable Kafka producer."""

    print(f"[KAFKA] Connecting to {config.KAFKA_BROKER}...")

    producer = KafkaProducer(
        bootstrap_servers=[config.KAFKA_BROKER],
        client_id="aeropulse-weather-producer",
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(
            value,
            separators=(",", ":"),
            ensure_ascii=False
        ).encode("utf-8"),
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=1,
        compression_type="gzip",
        request_timeout_ms=30000,
    )

    print("[KAFKA] Connection initialized.")
    print(f"[KAFKA] Target topic: {config.KAFKA_TOPIC_WEATHER}")

    return producer


# ---------------------------------------------------------------------
# API REQUEST HELPER
# ---------------------------------------------------------------------

def get_json(
    session: requests.Session,
    url: str,
    params: dict[str, Any],
    source_name: str
) -> Any | None:
    """
    Make one API request.

    No automatic retries are performed.
    HTTP 204 means the request succeeded but no report is available.
    HTTP 429 is reported without retrying.
    """

    try:
        response = session.get(
            url,
            params=params,
            timeout=config.API_TIMEOUT_SECONDS
        )

        if response.status_code == 204:
            print(f"[{source_name}] No data currently available.")
            return None

        if response.status_code == 429:
            print(
                f"[{source_name}] Rate limited. "
                f"Retry-After: {response.headers.get('Retry-After')}"
            )
            return None

        response.raise_for_status()

        return response.json()

    except requests.RequestException as exc:
        print(f"[{source_name}] Network/API error: {exc}")
        return None

    except ValueError as exc:
        print(f"[{source_name}] Invalid JSON response: {exc}")
        return None


# ---------------------------------------------------------------------
# KAFKA PUBLISH HELPER
# ---------------------------------------------------------------------

def publish_event(
    producer: KafkaProducer,
    event: dict[str, Any]
) -> bool:
    """Publish one weather event and wait for Kafka acknowledgement."""

    try:
        future = producer.send(
            config.KAFKA_TOPIC_WEATHER,
            key=config.AIRPORT_ICAO,
            value=event
        )

        metadata = future.get(timeout=30)

        print(
            f"[PUBLISHED] "
            f"type={event['event_type']} | "
            f"topic={metadata.topic} | "
            f"partition={metadata.partition} | "
            f"offset={metadata.offset}"
        )

        return True

    except (KafkaError, TimeoutError) as exc:
        print(
            f"[KAFKA ERROR] "
            f"Could not publish {event.get('event_type')}: {exc}"
        )
        return False


# ---------------------------------------------------------------------
# 1. AVIATIONWEATHER.GOV - METAR
# ---------------------------------------------------------------------

def fetch_metar(
    session: requests.Session,
    producer: KafkaProducer
) -> int:
    """
    Fetch the latest METAR for Bengaluru airport.

    METAR = observed airport weather.
    """

    print("\n[METAR] Fetching VOBL airport observation...")

    params = {
        "ids": config.AIRPORT_ICAO,
        "format": "json",
    }

    records = get_json(
        session,
        METAR_URL,
        params,
        "METAR"
    )

    if not records:
        return 0

    if isinstance(records, dict):
        records = [records]

    published = 0

    for record in records:
        if not isinstance(record, dict):
            continue

        observation_time = record.get("obsTime")
        report_time = record.get("reportTime")

        event = {
            "schema_version": 1,
            "event_id": make_event_id(
                "metar_observation",
                observation_time,
                record.get("metarType", "")
            ),
            "event_type": "metar_observation",
            "source": "aviationweather.gov",
            "airport_iata": config.AIRPORT_IATA,
            "airport_icao": config.AIRPORT_ICAO,
            "fetched_at": utc_now(),
            "source_timestamp": report_time,
            "payload": record,
        }

        print(
            f"[METAR] "
            f"Temperature={record.get('temp')}°C | "
            f"Wind={record.get('wdir')}°/"
            f"{record.get('wspd')} | "
            f"Category={record.get('fltCat')} | "
            f"Report={record.get('rawOb')}"
        )

        if publish_event(producer, event):
            published += 1

    return published


# ---------------------------------------------------------------------
# 2. AVIATIONWEATHER.GOV - TAF
# ---------------------------------------------------------------------

def fetch_taf(
    session: requests.Session,
    producer: KafkaProducer
) -> int:
    """
    Fetch the latest TAF for Bengaluru airport.

    TAF = airport-specific forecast with forecast periods.
    """

    print("\n[TAF] Fetching VOBL airport forecast...")

    params = {
        "ids": config.AIRPORT_ICAO,
        "format": "json",
    }

    records = get_json(
        session,
        TAF_URL,
        params,
        "TAF"
    )

    if not records:
        return 0

    if isinstance(records, dict):
        records = [records]

    published = 0

    for record in records:
        if not isinstance(record, dict):
            continue

        issue_time = record.get("issueTime")
        valid_from = record.get("validTimeFrom")
        valid_to = record.get("validTimeTo")

        event = {
            "schema_version": 1,
            "event_id": make_event_id(
                "taf_forecast",
                issue_time,
                f"{valid_from}|{valid_to}"
            ),
            "event_type": "taf_forecast",
            "source": "aviationweather.gov",
            "airport_iata": config.AIRPORT_IATA,
            "airport_icao": config.AIRPORT_ICAO,
            "fetched_at": utc_now(),
            "source_timestamp": issue_time,
            "payload": record,
        }

        print(
            f"[TAF] "
            f"Issued={issue_time} | "
            f"Forecast periods={len(record.get('fcsts') or [])} | "
            f"Raw TAF={record.get('rawTAF')}"
        )

        if publish_event(producer, event):
            published += 1

    return published


# ---------------------------------------------------------------------
# 3. OPEN-METEO - CURRENT CONDITIONS + HOURLY FORECAST
# ---------------------------------------------------------------------

def fetch_open_meteo(
    session: requests.Session,
    producer: KafkaProducer
) -> int:
    """
    Fetch model-based weather conditions and hourly forecast.

    Current model conditions are kept distinct from METAR observations.
    """

    print("\n[OPEN-METEO] Fetching BLR weather model data...")

    params = {
        "latitude": config.AIRPORT_LAT,
        "longitude": config.AIRPORT_LON,

        "current": (
            "temperature_2m,"
            "relative_humidity_2m,"
            "apparent_temperature,"
            "precipitation,"
            "weather_code,"
            "cloud_cover,"
            "pressure_msl,"
            "wind_speed_10m,"
            "wind_direction_10m,"
            "wind_gusts_10m"
        ),

        "hourly": (
            "temperature_2m,"
            "relative_humidity_2m,"
            "precipitation_probability,"
            "precipitation,"
            "visibility,"
            "cloud_cover,"
            "wind_speed_10m,"
            "wind_direction_10m,"
            "wind_gusts_10m,"
            "weather_code"
        ),

        "forecast_days": 2,
        "timezone": "Asia/Kolkata",
        "wind_speed_unit": "kmh",
    }

    data = get_json(
        session,
        OPEN_METEO_URL,
        params,
        "OPEN-METEO"
    )

    if not isinstance(data, dict):
        return 0

    current = data.get("current") or {}
    hourly = data.get("hourly") or {}

    event = {
        "schema_version": 1,
        "event_id": make_event_id(
            "model_weather_snapshot",
            current.get("time", "unknown")
        ),
        "event_type": "model_weather_snapshot",
        "source": "open-meteo",
        "airport_iata": config.AIRPORT_IATA,
        "airport_icao": config.AIRPORT_ICAO,
        "fetched_at": utc_now(),
        "source_timestamp": current.get("time"),
        "payload": data,
    }

    print(
        f"[OPEN-METEO] "
        f"Model time={current.get('time')} | "
        f"Temperature={current.get('temperature_2m')}°C | "
        f"Humidity={current.get('relative_humidity_2m')}% | "
        f"Wind={current.get('wind_speed_10m')} km/h | "
        f"Hourly periods={len(hourly.get('time') or [])}"
    )

    return 1 if publish_event(producer, event) else 0


# ---------------------------------------------------------------------
# ONE COLLECTION CYCLE
# ---------------------------------------------------------------------

def collect_weather(
    session: requests.Session,
    producer: KafkaProducer
) -> None:
    """Fetch all three weather products in one collection cycle."""

    print("\n" + "=" * 65)
    print("AEROPULSE WEATHER COLLECTION")
    print(f"Airport: {config.AIRPORT_IATA} / {config.AIRPORT_ICAO}")
    print(f"Started UTC: {utc_now()}")
    print("=" * 65)

    total_published = 0

    total_published += fetch_metar(session, producer)
    total_published += fetch_taf(session, producer)
    total_published += fetch_open_meteo(session, producer)

    try:
        producer.flush(timeout=30)
    except KafkaError as exc:
        print(f"[KAFKA ERROR] Flush failed: {exc}")

    print("\n" + "-" * 65)
    print(f"Weather events acknowledged by Kafka: {total_published}")
    print(f"Collection completed UTC: {utc_now()}")
    print("-" * 65)


# ---------------------------------------------------------------------
# MAIN
# ---------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(
        description="AeroPulse airport weather streaming producer"
    )

    parser.add_argument(
        "--once",
        action="store_true",
        help="Collect weather once and exit."
    )

    parser.add_argument(
        "--interval",
        type=int,
        default=config.WEATHER_POLL_SECONDS,
        help="Polling interval in seconds."
    )

    args = parser.parse_args()

    if args.interval < 300:
        parser.error(
            "Use an interval of at least 300 seconds "
            "to avoid unnecessarily frequent API requests."
        )

    session = requests.Session()
    session.headers.update({
        "User-Agent": USER_AGENT,
        "Accept": "application/json",
    })

    producer = None

    try:
        producer = create_kafka_producer()

        if args.once:
            collect_weather(session, producer)
            return

        print(
            f"\n[STARTED] Weather polling every {args.interval} seconds."
        )
        print("Press Ctrl+C to stop.")

        while True:
            collect_weather(session, producer)

            print(
                f"\n[WAITING] Next weather collection in "
                f"{args.interval} seconds."
            )

            time.sleep(args.interval)

    except KeyboardInterrupt:
        print("\n[STOPPED] Weather producer stopped by user.")

    finally:
        if producer is not None:
            producer.flush()
            producer.close()

        session.close()


if __name__ == "__main__":
    main()
