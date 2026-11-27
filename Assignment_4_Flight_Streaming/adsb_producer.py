
"""
AeroPulse ADS-B Producer
------------------------
Collects nearby aircraft position reports from ADSB.lol
and publishes individual aircraft messages to Kafka.

Default:
    Bengaluru airport
    150 nautical mile radius
    One collection every 15 minutes

No API key is required for this initial integration.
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
# CONFIGURATION
# ---------------------------------------------------------------------

ADSB_BASE_URL = getattr(
    config,
    "ADSBLOL_BASE_URL",
    "https://api.adsb.lol"
).rstrip("/")

ADSB_TOPIC = "adsb_stream"

DEFAULT_RADIUS_NM = 150
DEFAULT_INTERVAL_SECONDS = 900

POSITION_FRESHNESS_SECONDS = 120

REQUEST_TIMEOUT_SECONDS = 25

USER_AGENT = "AeroPulse-Academic-Flight-Analytics/1.0"


# ---------------------------------------------------------------------
# HELPERS
# ---------------------------------------------------------------------

def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def safe_number(value: Any) -> float | None:
    if value is None:
        return None

    try:
        return float(value)
    except (ValueError, TypeError):
        return None


def normalize_callsign(value: Any) -> str | None:
    if value is None:
        return None

    value = str(value).strip()

    return value or None


# ---------------------------------------------------------------------
# KAFKA PRODUCER
# ---------------------------------------------------------------------

def create_kafka_producer() -> KafkaProducer:

    print(
        f"[KAFKA] Connecting to {config.KAFKA_BROKER}..."
    )

    producer = KafkaProducer(
        bootstrap_servers=[config.KAFKA_BROKER],
        client_id="aeropulse-adsb-producer",
        key_serializer=lambda value: value.encode("utf-8"),
        value_serializer=lambda value: json.dumps(
            value,
            ensure_ascii=False,
            separators=(",", ":"),
            default=str
        ).encode("utf-8"),
        acks="all",
        retries=5,
        max_in_flight_requests_per_connection=1,
        compression_type="gzip",
        request_timeout_ms=30000,
    )

    print("[KAFKA] Connected.")
    print(f"[KAFKA] Topic: {ADSB_TOPIC}")

    return producer


# ---------------------------------------------------------------------
# ADSB.LOL API REQUEST
# ---------------------------------------------------------------------

def fetch_aircraft(
    session: requests.Session,
    radius_nm: int
) -> dict[str, Any] | None:

    latitude = config.AIRPORT_LAT
    longitude = config.AIRPORT_LON

    url = (
        f"{ADSB_BASE_URL}/v2/point/"
        f"{latitude}/{longitude}/{radius_nm}"
    )

    print("\n[ADSB] Requesting aircraft around Bengaluru...")
    print(f"[ADSB] Search radius: {radius_nm} NM")

    try:
        response = session.get(
            url,
            timeout=REQUEST_TIMEOUT_SECONDS
        )

        print(f"[ADSB] HTTP status: {response.status_code}")

        if response.status_code == 429:
            print(
                "[ADSB] Rate limited. Retry-After:",
                response.headers.get("Retry-After")
            )
            print("[ADSB] No automatic retry will be attempted.")
            return None

        response.raise_for_status()

        payload = response.json()

        if not isinstance(payload, dict):
            print("[ADSB ERROR] Unexpected API response format.")
            return None

        aircraft = payload.get("ac") or []

        if not isinstance(aircraft, list):
            print("[ADSB ERROR] Aircraft collection is not a list.")
            return None

        return payload

    except requests.RequestException as exc:
        print(f"[ADSB ERROR] API request failed: {exc}")
        return None

    except ValueError as exc:
        print(f"[ADSB ERROR] Invalid JSON response: {exc}")
        return None


# ---------------------------------------------------------------------
# NORMALIZE ONE AIRCRAFT RECORD
# ---------------------------------------------------------------------

def build_aircraft_event(
    aircraft: dict[str, Any],
    batch_id: str,
    fetched_at: datetime,
    radius_nm: int
) -> dict[str, Any] | None:

    if not isinstance(aircraft, dict):
        return None

    icao24 = str(
        aircraft.get("hex") or ""
    ).strip().lower()

    if not icao24:
        return None

    latitude = safe_number(aircraft.get("lat"))
    longitude = safe_number(aircraft.get("lon"))

    position_age = safe_number(
        aircraft.get("seen_pos")
    )

    has_position = (
        latitude is not None
        and longitude is not None
    )

    position_is_fresh = (
        has_position
        and position_age is not None
        and position_age <= POSITION_FRESHNESS_SECONDS
    )

    altitude_baro_raw = aircraft.get("alt_baro")

    is_on_ground = (
        str(altitude_baro_raw).strip().lower() == "ground"
        or aircraft.get("on_ground") is True
    )

    event_id = f"{icao24}|{batch_id}"

    normalized = {
        "icao24": icao24,
        "callsign": normalize_callsign(
            aircraft.get("flight")
        ),
        "registration": aircraft.get("r"),
        "aircraft_type": aircraft.get("t"),

        "latitude": latitude,
        "longitude": longitude,

        "altitude_baro_ft": (
            safe_number(altitude_baro_raw)
            if not is_on_ground
            else None
        ),
        "altitude_geom_ft": safe_number(
            aircraft.get("alt_geom")
        ),

        # ADS-B ground speed is represented in knots.
        "ground_speed_kt": safe_number(
            aircraft.get("gs")
        ),

        "track_deg": safe_number(
            aircraft.get("track")
        ),

        "position_age_seconds": position_age,
        "position_is_fresh": position_is_fresh,
        "has_position": has_position,
        "is_on_ground": is_on_ground,

        "baro_rate_raw": aircraft.get("baro_rate"),
        "squawk": aircraft.get("squawk"),
        "category": aircraft.get("category"),
        "emergency": aircraft.get("emergency"),
    }

    return {
        "schema_version": 1,
        "event_id": event_id,
        "event_type": "aircraft_position",
        "source": "adsb.lol",
        "airport_reference": {
            "iata": config.AIRPORT_IATA,
            "icao": config.AIRPORT_ICAO,
            "latitude": config.AIRPORT_LAT,
            "longitude": config.AIRPORT_LON,
            "radius_nm": radius_nm,
        },
        "batch_id": batch_id,
        "fetched_at": fetched_at.isoformat(),
        "aircraft": normalized,

        # Preserve the original API record for auditability.
        "raw_payload": aircraft,
    }


# ---------------------------------------------------------------------
# PUBLISH TO KAFKA
# ---------------------------------------------------------------------

def publish_events(
    producer: KafkaProducer,
    events: list[dict[str, Any]]
) -> tuple[int, int]:

    acknowledged = 0
    failed = 0

    for event in events:

        icao24 = event["aircraft"]["icao24"]

        try:
            future = producer.send(
                ADSB_TOPIC,
                key=icao24,
                value=event
            )

            metadata = future.get(timeout=30)

            acknowledged += 1

            print(
                f"[PUBLISHED] "
                f"{icao24} | "
                f"{event['aircraft']['callsign'] or 'NO CALLSIGN'} | "
                f"offset={metadata.offset}"
            )

        except (KafkaError, TimeoutError) as exc:

            failed += 1

            print(
                f"[KAFKA ERROR] "
                f"{icao24}: {exc}"
            )

    try:
        producer.flush(timeout=30)
    except KafkaError as exc:
        print(f"[KAFKA ERROR] Flush failed: {exc}")

    return acknowledged, failed


# ---------------------------------------------------------------------
# ONE COLLECTION CYCLE
# ---------------------------------------------------------------------

def collect_once(
    session: requests.Session,
    producer: KafkaProducer,
    radius_nm: int
) -> None:

    fetched_at = utc_now()

    batch_id = fetched_at.strftime(
        "%Y%m%dT%H%M%S%fZ"
    )

    payload = fetch_aircraft(
        session,
        radius_nm
    )

    if payload is None:
        print("[ADSB] Collection failed; no messages published.")
        return

    aircraft_records = payload.get("ac") or []

    events = []

    for record in aircraft_records:

        event = build_aircraft_event(
            record,
            batch_id,
            fetched_at,
            radius_nm
        )

        if event is not None:
            events.append(event)

    positioned = [
        event for event in events
        if event["aircraft"]["has_position"]
    ]

    fresh = [
        event for event in positioned
        if event["aircraft"]["position_is_fresh"]
    ]

    print("\n========== ADS-B COLLECTION ==========")

    print("Airport:", config.AIRPORT_IATA)
    print("API total:", payload.get("total"))
    print("Records received:", len(aircraft_records))
    print("Valid aircraft records:", len(events))
    print("Records with coordinates:", len(positioned))
    print("Fresh positions (<=120 sec):", len(fresh))

    print("\nPublishing aircraft records...")

    acknowledged, failed = publish_events(
        producer,
        events
    )

    print("\n========== COLLECTION SUMMARY ==========")
    print("Kafka acknowledged:", acknowledged)
    print("Kafka failed:", failed)
    print("Batch ID:", batch_id)
    print("========================================")


# ---------------------------------------------------------------------
# MAIN
# ---------------------------------------------------------------------

def main():

    parser = argparse.ArgumentParser(
        description="AeroPulse live ADS-B producer"
    )

    parser.add_argument(
        "--once",
        action="store_true",
        help="Collect one snapshot and exit."
    )

    parser.add_argument(
        "--radius",
        type=int,
        default=DEFAULT_RADIUS_NM,
        help="Search radius in nautical miles (0-250)."
    )

    parser.add_argument(
        "--interval",
        type=int,
        default=DEFAULT_INTERVAL_SECONDS,
        help="Polling interval in seconds."
    )

    args = parser.parse_args()

    if not 0 <= args.radius <= 250:
        parser.error("Radius must be between 0 and 250 NM.")

    if args.interval < 300:
        parser.error(
            "Use at least 300 seconds between API polls."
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

            collect_once(
                session,
                producer,
                args.radius
            )

            return

        print(
            f"\n[STARTED] ADS-B polling every "
            f"{args.interval} seconds."
        )

        print("Press Ctrl+C to stop.")

        while True:

            collect_once(
                session,
                producer,
                args.radius
            )

            print(
                f"\n[WAITING] Next collection in "
                f"{args.interval} seconds."
            )

            time.sleep(args.interval)

    except KeyboardInterrupt:

        print("\n[STOPPED] ADS-B producer stopped.")

    finally:

        if producer is not None:
            producer.flush()
            producer.close()

        session.close()


if __name__ == "__main__":
    main()
