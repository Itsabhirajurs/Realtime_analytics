
"""
AeroPulse Weather PostgreSQL Sink
---------------------------------
Consumes weather events from Kafka and stores them in PostgreSQL.

Supported event types:
    metar_observation
    taf_forecast
    model_weather_snapshot

Reliability:
    - Manual Kafka offset commits
    - PostgreSQL transaction per message
    - Idempotent inserts
    - Rejected messages recorded in an error table
"""

from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import psycopg2
from psycopg2.extras import Json

from kafka import KafkaConsumer
from kafka import TopicPartition
from kafka.structs import OffsetAndMetadata
from kafka.errors import KafkaError

import config


CONSUMER_GROUP = "aeropulse_weather_postgres_sink_v1"


# ---------------------------------------------------------------------
# HELPERS
# ---------------------------------------------------------------------

class InvalidWeatherMessage(Exception):
    """A message is invalid and should be recorded as rejected."""


def json_adapter(value):
    """Convert Python objects to PostgreSQL JSONB."""
    return Json(
        value,
        dumps=lambda obj: json.dumps(
            obj,
            ensure_ascii=False,
            default=str
        )
    )


def safe_number(value):
    """Convert a value to float, or return None."""
    if value is None:
        return None

    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def safe_integer(value):
    """Convert a value to integer, or return None."""
    if value is None:
        return None

    try:
        return int(float(value))
    except (TypeError, ValueError):
        return None


def parse_timestamp(value, timezone_name="UTC"):
    """
    Parse Unix timestamps or ISO timestamps into aware datetimes.

    Naive timestamps are interpreted in the supplied timezone.
    """

    if value is None:
        return None

    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(
            value,
            tz=timezone.utc
        )

    text = str(value).strip()

    if not text:
        return None

    if text.endswith("Z"):
        text = text[:-1] + "+00:00"

    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None

    if parsed.tzinfo is None:
        parsed = parsed.replace(
            tzinfo=ZoneInfo(timezone_name)
        )

    return parsed


def required_event_fields(event):
    """Validate the common event envelope."""

    if not isinstance(event, dict):
        raise InvalidWeatherMessage(
            "Message root must be a JSON object."
        )

    required = [
        "event_id",
        "event_type",
        "source",
        "airport_iata",
        "airport_icao",
        "fetched_at",
        "payload",
    ]

    missing = [
        key for key in required
        if key not in event
    ]

    if missing:
        raise InvalidWeatherMessage(
            f"Missing event fields: {missing}"
        )

    if not isinstance(event["payload"], dict):
        raise InvalidWeatherMessage(
            "Event payload must be a JSON object."
        )

    allowed = {
        "metar_observation",
        "taf_forecast",
        "model_weather_snapshot",
    }

    if event["event_type"] not in allowed:
        raise InvalidWeatherMessage(
            f"Unsupported event type: {event['event_type']}"
        )

    if not event["event_id"]:
        raise InvalidWeatherMessage("Empty event_id.")


# ---------------------------------------------------------------------
# DATABASE CONNECTION
# ---------------------------------------------------------------------

def connect_database():
    print("[POSTGRES] Connecting to AeroPulse database...")

    conn = psycopg2.connect(**config.POSTGRES_CONFIG)

    print("[POSTGRES] Connected successfully.")
    return conn


# ---------------------------------------------------------------------
# COMMON EVENT STORAGE
# ---------------------------------------------------------------------

def insert_common_event(cur, event, message):
    """
    Insert the original event and Kafka provenance.

    The original payload is retained for traceability.
    """

    cur.execute(
        """
        INSERT INTO aeropulse_weather_events (
            event_id,
            event_type,
            source,
            airport_iata,
            airport_icao,
            fetched_at,
            source_timestamp,
            payload,
            kafka_topic,
            kafka_partition,
            kafka_offset
        )
        VALUES (
            %s, %s, %s, %s, %s, %s, %s, %s,
            %s, %s, %s
        )
        ON CONFLICT (event_id) DO NOTHING
        RETURNING event_id
        """,
        (
            event["event_id"],
            event["event_type"],
            event["source"],
            event["airport_iata"],
            event["airport_icao"],
            parse_timestamp(event["fetched_at"]),
            (
                str(event["source_timestamp"])
                if event.get("source_timestamp") is not None
                else None
            ),
            json_adapter(event["payload"]),
            message.topic,
            message.partition,
            message.offset,
        )
    )

    inserted = cur.fetchone() is not None
    return inserted


# ---------------------------------------------------------------------
# 1. METAR STORAGE
# ---------------------------------------------------------------------

def store_metar(cur, event):
    payload = event["payload"]

    cur.execute(
        """
        INSERT INTO aeropulse_weather_metar (
            event_id,
            airport_icao,
            observation_time,
            report_time,
            temperature_c,
            dewpoint_c,
            wind_direction_deg,
            wind_speed_kt,
            visibility_raw,
            altimeter_hpa,
            flight_category,
            sky_condition,
            raw_metar,
            raw_payload
        )
        VALUES (
            %s, %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s, %s
        )
        ON CONFLICT (event_id) DO NOTHING
        """,
        (
            event["event_id"],
            event["airport_icao"],
            parse_timestamp(payload.get("obsTime")),
            parse_timestamp(payload.get("reportTime")),
            safe_number(payload.get("temp")),
            safe_number(payload.get("dewp")),
            safe_integer(payload.get("wdir")),
            safe_number(payload.get("wspd")),
            (
                str(payload.get("visib"))
                if payload.get("visib") is not None
                else None
            ),
            safe_number(payload.get("altim")),
            payload.get("fltCat"),
            payload.get("cover"),
            payload.get("rawOb"),
            json_adapter(payload),
        )
    )


# ---------------------------------------------------------------------
# 2. TAF STORAGE
# ---------------------------------------------------------------------

def store_taf(cur, event):
    payload = event["payload"]

    periods = payload.get("fcsts") or []

    if not isinstance(periods, list):
        raise InvalidWeatherMessage(
            "TAF fcsts must be a list."
        )

    cur.execute(
        """
        INSERT INTO aeropulse_weather_taf (
            event_id,
            airport_icao,
            issue_time,
            valid_time_from,
            valid_time_to,
            raw_taf,
            forecast_periods,
            raw_payload
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (event_id) DO NOTHING
        """,
        (
            event["event_id"],
            event["airport_icao"],
            parse_timestamp(payload.get("issueTime")),
            parse_timestamp(payload.get("validTimeFrom")),
            parse_timestamp(payload.get("validTimeTo")),
            payload.get("rawTAF"),
            len(periods),
            json_adapter(payload),
        )
    )

    for index, period in enumerate(periods):
        if not isinstance(period, dict):
            continue

        cur.execute(
            """
            INSERT INTO aeropulse_weather_taf_periods (
                event_id,
                period_index,
                valid_from,
                valid_to,
                change_indicator,
                probability_pct,
                wind_direction_deg,
                wind_speed_kt,
                wind_gust_kt,
                visibility_sm,
                weather_code,
                cloud_layers,
                raw_period
            )
            VALUES (
                %s, %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s, %s
            )
            ON CONFLICT (event_id, period_index) DO NOTHING
            """,
            (
                event["event_id"],
                index,
                parse_timestamp(period.get("timeFrom")),
                parse_timestamp(period.get("timeTo")),
                period.get("fcstChange"),
                safe_number(period.get("probability")),
                safe_integer(period.get("wdir")),
                safe_number(period.get("wspd")),
                safe_number(period.get("wgst")),
                safe_number(period.get("visib")),
                period.get("wxString"),
                json_adapter(period.get("clouds") or []),
                json_adapter(period),
            )
        )


# ---------------------------------------------------------------------
# 3. OPEN-METEO CURRENT CONDITIONS AND HOURLY FORECASTS
# ---------------------------------------------------------------------

def store_model_weather(cur, event):
    payload = event["payload"]

    current = payload.get("current") or {}
    hourly = payload.get("hourly") or {}

    timezone_name = payload.get(
        "timezone",
        "UTC"
    )

    if not isinstance(current, dict):
        raise InvalidWeatherMessage(
            "Open-Meteo current data must be an object."
        )

    if not isinstance(hourly, dict):
        raise InvalidWeatherMessage(
            "Open-Meteo hourly data must be an object."
        )

    model_time = parse_timestamp(
        current.get("time"),
        timezone_name
    )

    cur.execute(
        """
        INSERT INTO aeropulse_weather_model_snapshots (
            event_id,
            airport_icao,
            model_time,
            model_timezone,
            latitude,
            longitude,
            temperature_c,
            relative_humidity_pct,
            apparent_temperature_c,
            precipitation_mm,
            weather_code,
            cloud_cover_pct,
            pressure_msl_hpa,
            wind_speed_kmh,
            wind_direction_deg,
            wind_gust_kmh,
            raw_payload
        )
        VALUES (
            %s, %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s, %s,
            %s, %s, %s
        )
        ON CONFLICT (event_id) DO NOTHING
        """,
        (
            event["event_id"],
            event["airport_icao"],
            model_time,
            timezone_name,
            safe_number(payload.get("latitude")),
            safe_number(payload.get("longitude")),
            safe_number(current.get("temperature_2m")),
            safe_number(current.get("relative_humidity_2m")),
            safe_number(current.get("apparent_temperature")),
            safe_number(current.get("precipitation")),
            safe_integer(current.get("weather_code")),
            safe_number(current.get("cloud_cover")),
            safe_number(current.get("pressure_msl")),
            safe_number(current.get("wind_speed_10m")),
            safe_number(current.get("wind_direction_10m")),
            safe_number(current.get("wind_gusts_10m")),
            json_adapter(payload),
        )
    )

    # Every hourly forecast variable is stored against its timestamp.
    times = hourly.get("time") or []

    if not isinstance(times, list):
        raise InvalidWeatherMessage(
            "Hourly time values must be a list."
        )

    hourly_fields = [
        "temperature_2m",
        "relative_humidity_2m",
        "precipitation_probability",
        "precipitation",
        "visibility",
        "cloud_cover",
        "wind_speed_10m",
        "wind_direction_10m",
        "wind_gusts_10m",
        "weather_code",
    ]

    for index, forecast_time in enumerate(times):
        raw_values = {
            field: (
                hourly[field][index]
                if isinstance(hourly.get(field), list)
                and index < len(hourly[field])
                else None
            )
            for field in hourly_fields
        }

        cur.execute(
            """
            INSERT INTO aeropulse_weather_hourly_forecasts (
                event_id,
                forecast_time,
                temperature_c,
                relative_humidity_pct,
                precipitation_prob_pct,
                precipitation_mm,
                visibility_m,
                cloud_cover_pct,
                wind_speed_kmh,
                wind_direction_deg,
                wind_gust_kmh,
                weather_code,
                raw_values
            )
            VALUES (
                %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s, %s, %s
            )
            ON CONFLICT (event_id, forecast_time) DO NOTHING
            """,
            (
                event["event_id"],
                parse_timestamp(forecast_time, timezone_name),
                safe_number(raw_values["temperature_2m"]),
                safe_number(raw_values["relative_humidity_2m"]),
                safe_number(raw_values["precipitation_probability"]),
                safe_number(raw_values["precipitation"]),
                safe_number(raw_values["visibility"]),
                safe_number(raw_values["cloud_cover"]),
                safe_number(raw_values["wind_speed_10m"]),
                safe_number(raw_values["wind_direction_10m"]),
                safe_number(raw_values["wind_gusts_10m"]),
                safe_integer(raw_values["weather_code"]),
                json_adapter(raw_values),
            )
        )


# ---------------------------------------------------------------------
# STORE ONE KAFKA MESSAGE
# ---------------------------------------------------------------------

def persist_message(conn, message):
    """
    Save one Kafka message in one PostgreSQL transaction.

    The parent event and all structured records either commit together
    or roll back together.
    """

    try:
        event = json.loads(
            message.value.decode("utf-8")
        )

        required_event_fields(event)

    except (
        UnicodeDecodeError,
        json.JSONDecodeError,
        InvalidWeatherMessage
    ) as exc:

        raw = (
            message.value.decode("utf-8", errors="replace")
            if message.value
            else ""
        )

        # A malformed message is durably recorded before its
        # Kafka offset is committed, preventing an endless poison loop.
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO aeropulse_weather_ingestion_errors (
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
                        str(exc),
                        raw,
                    )
                )

        return "REJECTED"

    # Valid event: persist parent and structured records together.
    with conn:
        with conn.cursor() as cur:

            inserted = insert_common_event(
                cur,
                event,
                message
            )

            event_type = event["event_type"]

            if event_type == "metar_observation":
                store_metar(cur, event)

            elif event_type == "taf_forecast":
                store_taf(cur, event)

            elif event_type == "model_weather_snapshot":
                store_model_weather(cur, event)

    return "INSERTED" if inserted else "DUPLICATE"


# ---------------------------------------------------------------------
# MAIN CONSUMER
# ---------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="AeroPulse weather Kafka-to-PostgreSQL sink"
    )

    parser.add_argument(
        "--max-messages",
        type=int,
        default=0,
        help="Stop after processing this many messages. 0 = continuous."
    )

    args = parser.parse_args()

    if args.max_messages < 0:
        parser.error("--max-messages cannot be negative.")

    consumer = None
    conn = None

    processed = 0
    inserted = 0
    duplicates = 0
    rejected = 0

    try:
        conn = connect_database()

        print(
            f"[KAFKA] Connecting to {config.KAFKA_BROKER}..."
        )

        consumer = KafkaConsumer(
            config.KAFKA_TOPIC_WEATHER,
            bootstrap_servers=[config.KAFKA_BROKER],
            group_id=CONSUMER_GROUP,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            consumer_timeout_ms=1000,
            value_deserializer=None,
            max_poll_records=20,
        )

        print("[KAFKA] Weather consumer started.")
        print(f"[KAFKA] Topic: {config.KAFKA_TOPIC_WEATHER}")
        print(f"[KAFKA] Group: {CONSUMER_GROUP}")
        print("[KAFKA] Automatic offset commits are disabled.")

        if args.max_messages:
            print(
                f"[MODE] Will stop after "
                f"{args.max_messages} messages."
            )
        else:
            print("[MODE] Continuous. Press Ctrl+C to stop.")

        while True:
            batches = consumer.poll(
                timeout_ms=1000,
                max_records=20
            )

            if not batches:
                continue

            for topic_partition, messages in batches.items():
                for message in messages:

                    try:
                        status = persist_message(
                            conn,
                            message
                        )

                        # Commit Kafka offset only after the
                        # PostgreSQL transaction has succeeded.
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
                            f"offset={message.offset} | "
                            f"partition={message.partition} | "
                            f"processed={processed}"
                        )

                    except Exception as exc:
                        # Do not commit the offset. Restarting
                        # the sink will allow this message to replay.
                        print(
                            f"[FATAL] Failed at "
                            f"partition={message.partition}, "
                            f"offset={message.offset}: {exc}"
                        )
                        raise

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
        print("\n[STOPPED] Weather sink stopped by user.")

    finally:
        print("\n========== WEATHER SINK SUMMARY ==========")
        print("Processed :", processed)
        print("Inserted  :", inserted)
        print("Duplicates:", duplicates)
        print("Rejected  :", rejected)
        print("==========================================")

        if consumer is not None:
            consumer.close()

        if conn is not None:
            conn.close()


if __name__ == "__main__":
    main()
