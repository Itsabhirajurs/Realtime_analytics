
"""
AeroPulse ADS-B PostgreSQL Sink
--------------------------------
Consumes aircraft-position messages from adsb_stream.

Stores:
1. Historical position events
2. Latest known state for each ICAO24 aircraft
3. Invalid messages in an ingestion error table

PostgreSQL commits happen before Kafka offsets are committed.
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone, timedelta

import psycopg2
from psycopg2.extras import Json

from kafka import KafkaConsumer, TopicPartition
from kafka.structs import OffsetAndMetadata
from kafka.errors import KafkaError

import config


TOPIC = "adsb_stream"
CONSUMER_GROUP = "aeropulse_adsb_postgres_sink_v1"


class InvalidMessage(Exception):
    """Raised when an ADS-B message fails validation."""


def json_adapter(value):
    return Json(
        value,
        dumps=lambda obj: json.dumps(
            obj,
            ensure_ascii=False,
            default=str
        )
    )


def number(value):
    if value is None:
        return None

    try:
        return float(value)
    except (ValueError, TypeError):
        return None


def parse_timestamp(value):
    if value is None:
        return None

    text = str(value).strip()

    if text.endswith("Z"):
        text = text[:-1] + "+00:00"

    parsed = datetime.fromisoformat(text)

    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)

    return parsed.astimezone(timezone.utc)


def validate_event(event):
    if not isinstance(event, dict):
        raise InvalidMessage("Message must be a JSON object.")

    for field in (
        "event_id",
        "event_type",
        "source",
        "airport_reference",
        "batch_id",
        "fetched_at",
        "aircraft",
        "raw_payload",
    ):
        if field not in event:
            raise InvalidMessage(f"Missing field: {field}")

    if event["event_type"] != "aircraft_position":
        raise InvalidMessage("Unexpected event_type.")

    aircraft = event["aircraft"]

    if not isinstance(aircraft, dict):
        raise InvalidMessage("aircraft must be an object.")

    icao24 = str(aircraft.get("icao24") or "").strip().lower()

    if not icao24 or len(icao24) > 6:
        raise InvalidMessage("Invalid ICAO24 identifier.")

    reference = event["airport_reference"]

    if not isinstance(reference, dict):
        raise InvalidMessage("airport_reference must be an object.")

    fetched_at = parse_timestamp(event["fetched_at"])

    lat = number(aircraft.get("latitude"))
    lon = number(aircraft.get("longitude"))

    if (lat is None) != (lon is None):
        raise InvalidMessage("Latitude and longitude must both exist or both be null.")

    if lat is not None:
        if not -90 <= lat <= 90:
            raise InvalidMessage("Latitude outside valid range.")

        if not -180 <= lon <= 180:
            raise InvalidMessage("Longitude outside valid range.")

    return aircraft, reference, fetched_at, icao24


def insert_error(conn, message, error, raw):
    with conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO aeropulse_adsb_ingestion_errors (
                    kafka_topic,
                    kafka_partition,
                    kafka_offset,
                    error_message,
                    raw_message
                )
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING
                """,
                (
                    message.topic,
                    message.partition,
                    message.offset,
                    str(error),
                    raw,
                )
            )


def persist_event(conn, message):
    """Persist one ADS-B event and update the current aircraft state."""

    try:
        raw = message.value.decode("utf-8")
        event = json.loads(raw)

        aircraft, reference, fetched_at, icao24 = validate_event(event)

    except (
        UnicodeDecodeError,
        json.JSONDecodeError,
        ValueError,
        InvalidMessage,
        TypeError
    ) as exc:

        raw = message.value.decode("utf-8", errors="replace")

        insert_error(
            conn,
            message,
            exc,
            raw
        )

        return "REJECTED"

    latitude = number(aircraft.get("latitude"))
    longitude = number(aircraft.get("longitude"))

    has_position = (
        latitude is not None
        and longitude is not None
    )

    position_age = number(
        aircraft.get("position_age_seconds")
    )

    position_observed_at = (
        fetched_at - timedelta(seconds=position_age)
        if has_position and position_age is not None
        else fetched_at if has_position
        else None
    )

    raw_payload = event["raw_payload"]

    # Some aircraft expose calc_track instead of track.
    track = number(aircraft.get("track_deg"))

    if track is None:
        track = number(raw_payload.get("calc_track"))

    baro_rate = number(
        aircraft.get("baro_rate_raw")
    )

    if baro_rate is None:
        baro_rate = number(
            raw_payload.get("geom_rate")
        )

    # The database event and current state are one transaction.
    with conn:
        with conn.cursor() as cur:

            cur.execute(
                """
                INSERT INTO aeropulse_adsb_events (
                    event_id,
                    icao24,
                    callsign,
                    registration,
                    aircraft_type,
                    airport_iata,
                    airport_icao,
                    batch_id,
                    source,
                    fetched_at,
                    position_observed_at,
                    latitude,
                    longitude,
                    altitude_baro_ft,
                    altitude_geom_ft,
                    ground_speed_kt,
                    track_deg,
                    baro_rate_fpm,
                    position_age_seconds,
                    position_is_fresh,
                    has_position,
                    is_on_ground,
                    squawk,
                    category,
                    emergency,
                    raw_payload,
                    kafka_topic,
                    kafka_partition,
                    kafka_offset
                )
                VALUES (
                    %s, %s, %s, %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s, %s, %s, %s, %s,
                    %s, %s
                )
                ON CONFLICT DO NOTHING
                RETURNING event_id
                """,
                (
                    event["event_id"],
                    icao24,
                    aircraft.get("callsign"),
                    aircraft.get("registration"),
                    aircraft.get("aircraft_type"),
                    reference.get("iata"),
                    reference.get("icao"),
                    event["batch_id"],
                    event["source"],
                    fetched_at,
                    position_observed_at,
                    latitude,
                    longitude,
                    number(aircraft.get("altitude_baro_ft")),
                    number(aircraft.get("altitude_geom_ft")),
                    number(aircraft.get("ground_speed_kt")),
                    track,
                    baro_rate,
                    position_age,
                    bool(aircraft.get("position_is_fresh", False)),
                    has_position,
                    bool(aircraft.get("is_on_ground", False)),
                    aircraft.get("squawk"),
                    aircraft.get("category"),
                    aircraft.get("emergency"),
                    json_adapter(raw_payload),
                    message.topic,
                    message.partition,
                    message.offset,
                )
            )

            inserted = cur.fetchone() is not None

            if not inserted:
                return "DUPLICATE"

            # Positionless messages remain in history, but must not
            # erase a previously known position in current state.
            if has_position:

                cur.execute(
                    """
                    INSERT INTO aeropulse_adsb_current_state (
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
                        position_age_seconds,
                        is_on_ground,
                        squawk,
                        category,
                        emergency,
                        last_message_at,
                        last_event_id,
                        raw_payload,
                        updated_at
                    )
                    VALUES (
                        %s, %s, %s, %s, %s, %s, %s,
                        %s, %s, %s, %s, %s, %s, %s,
                        %s, %s, %s, %s, %s, %s, %s,
                        %s, NOW()
                    )
                    ON CONFLICT (icao24)
                    DO UPDATE SET
                        callsign = EXCLUDED.callsign,
                        registration = EXCLUDED.registration,
                        aircraft_type = EXCLUDED.aircraft_type,
                        airport_iata = EXCLUDED.airport_iata,
                        airport_icao = EXCLUDED.airport_icao,
                        latitude = EXCLUDED.latitude,
                        longitude = EXCLUDED.longitude,
                        altitude_baro_ft = EXCLUDED.altitude_baro_ft,
                        altitude_geom_ft = EXCLUDED.altitude_geom_ft,
                        ground_speed_kt = EXCLUDED.ground_speed_kt,
                        track_deg = EXCLUDED.track_deg,
                        baro_rate_fpm = EXCLUDED.baro_rate_fpm,
                        position_observed_at = EXCLUDED.position_observed_at,
                        position_age_seconds = EXCLUDED.position_age_seconds,
                        is_on_ground = EXCLUDED.is_on_ground,
                        squawk = EXCLUDED.squawk,
                        category = EXCLUDED.category,
                        emergency = EXCLUDED.emergency,
                        last_message_at = EXCLUDED.last_message_at,
                        last_event_id = EXCLUDED.last_event_id,
                        raw_payload = EXCLUDED.raw_payload,
                        updated_at = NOW()
                    WHERE EXCLUDED.position_observed_at >
                        aeropulse_adsb_current_state.position_observed_at
                    """,
                    (
                        icao24,
                        aircraft.get("callsign"),
                        aircraft.get("registration"),
                        aircraft.get("aircraft_type"),
                        reference.get("iata"),
                        reference.get("icao"),
                        latitude,
                        longitude,
                        number(aircraft.get("altitude_baro_ft")),
                        number(aircraft.get("altitude_geom_ft")),
                        number(aircraft.get("ground_speed_kt")),
                        track,
                        baro_rate,
                        position_observed_at,
                        position_age,
                        bool(aircraft.get("is_on_ground", False)),
                        aircraft.get("squawk"),
                        aircraft.get("category"),
                        aircraft.get("emergency"),
                        fetched_at,
                        event["event_id"],
                        json_adapter(raw_payload),
                    )
                )

    return "INSERTED"


def main():
    parser = argparse.ArgumentParser(
        description="AeroPulse ADS-B Kafka-to-PostgreSQL sink"
    )

    parser.add_argument(
        "--max-messages",
        type=int,
        default=0,
        help="Stop after N messages. Default 0 means continuous."
    )

    args = parser.parse_args()

    if args.max_messages < 0:
        parser.error("--max-messages cannot be negative.")

    conn = None
    consumer = None

    processed = 0
    inserted = 0
    duplicates = 0
    rejected = 0

    try:
        print("[POSTGRES] Connecting to AeroPulse database...")
        conn = psycopg2.connect(**config.POSTGRES_CONFIG)
        print("[POSTGRES] Connected successfully.")

        print(f"[KAFKA] Connecting to {config.KAFKA_BROKER}...")

        consumer = KafkaConsumer(
            TOPIC,
            bootstrap_servers=[config.KAFKA_BROKER],
            group_id=CONSUMER_GROUP,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            value_deserializer=None,
            max_poll_records=20,
        )

        print("[KAFKA] ADS-B consumer started.")
        print("[KAFKA] Topic:", TOPIC)
        print("[KAFKA] Group:", CONSUMER_GROUP)
        print("[KAFKA] Automatic commits disabled.")

        if args.max_messages:
            print(f"[MODE] Stop after {args.max_messages} messages.")
        else:
            print("[MODE] Continuous. Press Ctrl+C to stop.")

        while True:
            batches = consumer.poll(
                timeout_ms=1000,
                max_records=20
            )

            if not batches:
                continue

            for _, messages in batches.items():
                for message in messages:

                    status = persist_event(
                        conn,
                        message
                    )

                    # Commit only after the database transaction succeeds.
                    leader_epoch = getattr(
                        message,
                        "leader_epoch",
                        None
                    )

                    if leader_epoch is None:
                        leader_epoch = -1

                    consumer.commit(
                        offsets={
                            TopicPartition(
                                message.topic,
                                message.partition
                            ): OffsetAndMetadata(
                                message.offset + 1,
                                "",
                                leader_epoch
                            )
                        }
                    )

                    processed += 1

                    if status == "INSERTED":
                        inserted += 1
                    elif status == "DUPLICATE":
                        duplicates += 1
                    elif status == "REJECTED":
                        rejected += 1

                    print(
                        f"[{status}] "
                        f"icao24={message.key.decode('utf-8') if message.key else 'unknown'} "
                        f"| offset={message.offset} "
                        f"| processed={processed}"
                    )

                    if (
                        args.max_messages
                        and processed >= args.max_messages
                    ):
                        break

                if (
                    args.max_messages
                    and processed >= args.max_messages
                ):
                    break

            if (
                args.max_messages
                and processed >= args.max_messages
            ):
                break

    except KeyboardInterrupt:
        print("\n[STOPPED] ADS-B sink stopped by user.")

    finally:
        print("\n========== ADS-B SINK SUMMARY ==========")
        print("Processed :", processed)
        print("Inserted  :", inserted)
        print("Duplicates:", duplicates)
        print("Rejected  :", rejected)
        print("========================================")

        if consumer is not None:
            consumer.close()

        if conn is not None:
            conn.close()


if __name__ == "__main__":
    main()
