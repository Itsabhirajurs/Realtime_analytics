"""
AeroPulse: Reliable Kafka-to-PostgreSQL persistence consumer.

Architecture:
    Kafka (flight_enriched)
        |
        v
    Validate enriched flight event
        |
        v
    PostgreSQL transaction
        |
        +--> Immutable flight event history
        |
        +--> Latest flight state
        |
        +--> Deduplicated alerts
        |
        v
    Commit Kafka offset

Delivery semantics:
    At-least-once Kafka consumption with idempotent database writes.

Important:
    PostgreSQL commits before Kafka offsets are committed.
    Replayed messages are handled using event_id uniqueness.
"""

import argparse
import json
import logging
import math

from datetime import date, datetime, timezone

import psycopg2

from psycopg2.extras import Json

from kafka import KafkaConsumer

from kafka.structs import (
    OffsetAndMetadata,
    TopicPartition,
)

from config import (
    KAFKA_BROKER,
    KAFKA_TOPIC_ENRICHED,
    POSTGRES_CONFIG,
    validate_postgres_config,
)


# =====================================================================
# 1. LOGGING
# =====================================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger("aeropulse.postgres_sink")


# =====================================================================
# 2. KAFKA CONFIGURATION
# =====================================================================

CONSUMER_GROUP = "aeropulse_postgres_sink_v1"

CONSUMER_CLIENT_ID = "aeropulse-postgres-sink"


# =====================================================================
# 3. DATABASE EVENT SCHEMA
# =====================================================================

EVENT_COLUMNS = [

    "event_id",
    "flight_identity",
    "flight_key",

    "source",
    "data_mode",

    "is_cache_replay",
    "is_fresh_api_snapshot",

    "source_snapshot_at",
    "source_observed_at",
    "ingested_at",

    "flight_iata",
    "flight_number",
    "flight_icao",

    "airline_name",
    "airline_iata",
    "airline_icao",

    "flight_status",

    "dep_airport",
    "dep_iata",

    "arr_airport",
    "arr_iata",

    "dep_delay",
    "arr_delay",

    "delay_status",
    "delay_data_quality",

    "latitude",
    "longitude",

    "altitude_m",
    "speed_kmh",
    "vertical_rate_source_units",
    "heading_degrees",

    "is_ground",

    "icao24",
    "registration",
    "aircraft_type",

    "flight_date",

    "has_position",
    "source_observation_time_known",

    "dep_terminal",
    "dep_gate",
    "dep_scheduled",
    "dep_estimated",
    "dep_actual",
    "dep_actual_runway",

    "arr_terminal",
    "arr_gate",
    "arr_baggage",
    "arr_scheduled",
    "arr_estimated",
    "arr_actual",
    "arr_actual_runway",

    "flight_phase",
    "telemetry_quality",
    "telemetry_anomaly",

    "is_blr_route",

    "quality_flags",

    "processed_at",
]


# =====================================================================
# 4. FIELD TYPES
# =====================================================================

TEXT_FIELDS = {

    "event_id",
    "flight_identity",
    "flight_key",

    "source",
    "data_mode",

    "flight_iata",
    "flight_number",
    "flight_icao",

    "airline_name",
    "airline_iata",
    "airline_icao",

    "flight_status",

    "dep_airport",
    "dep_iata",

    "arr_airport",
    "arr_iata",

    "delay_status",
    "delay_data_quality",

    "icao24",
    "registration",
    "aircraft_type",

    "dep_terminal",
    "dep_gate",

    "arr_terminal",
    "arr_gate",
    "arr_baggage",

    "flight_phase",
    "telemetry_quality",
    "telemetry_anomaly",
}


TIMESTAMP_FIELDS = {

    "source_snapshot_at",
    "source_observed_at",
    "ingested_at",

    "dep_scheduled",
    "dep_estimated",
    "dep_actual",
    "dep_actual_runway",

    "arr_scheduled",
    "arr_estimated",
    "arr_actual",
    "arr_actual_runway",

    "processed_at",
}


FLOAT_FIELDS = {

    "latitude",
    "longitude",

    "altitude_m",
    "speed_kmh",

    "vertical_rate_source_units",
    "heading_degrees",
}


INTEGER_FIELDS = {

    "dep_delay",
    "arr_delay",
}


BOOLEAN_FIELDS = {

    "is_cache_replay",
    "is_fresh_api_snapshot",

    "is_ground",

    "has_position",
    "source_observation_time_known",

    "is_blr_route",
}


# =====================================================================
# 5. CURRENT FLIGHT STATE COLUMNS
# =====================================================================

CURRENT_STATE_COLUMNS = [

    "flight_identity",
    "event_id",
    "flight_key",

    "flight_iata",
    "airline_name",

    "dep_iata",
    "arr_iata",

    "flight_status",

    "dep_delay",
    "arr_delay",

    "delay_status",
    "delay_data_quality",

    "latitude",
    "longitude",

    "altitude_m",
    "speed_kmh",
    "heading_degrees",

    "is_ground",

    "flight_phase",
    "telemetry_quality",
    "telemetry_anomaly",

    "dep_terminal",
    "dep_gate",
    "dep_scheduled",
    "dep_estimated",
    "dep_actual",

    "arr_terminal",
    "arr_gate",
    "arr_baggage",
    "arr_scheduled",
    "arr_estimated",
    "arr_actual",

    "source_observed_at",

    "data_mode",
    "is_cache_replay",
    "is_fresh_api_snapshot",
]


# =====================================================================
# 6. SQL: INSERT FLIGHT EVENT
# =====================================================================

_event_placeholders = ", ".join(
    ["%s"] * (len(EVENT_COLUMNS) + 4)
)

EVENT_INSERT_SQL = f"""
INSERT INTO aeropulse_flight_events (

    {", ".join(EVENT_COLUMNS)},

    kafka_topic,
    kafka_partition,
    kafka_offset,

    raw_event

)

VALUES ({_event_placeholders})

ON CONFLICT (event_id) DO NOTHING;
"""


# =====================================================================
# 7. SQL: UPDATE LATEST FLIGHT STATE
# =====================================================================

_state_assignments = ", ".join(

    f"{column} = EXCLUDED.{column}"

    for column in CURRENT_STATE_COLUMNS

    if column != "flight_identity"

)


CURRENT_STATE_UPSERT_SQL = f"""
INSERT INTO aeropulse_flight_current_state (

    {", ".join(CURRENT_STATE_COLUMNS)}

)

VALUES (

    {", ".join(["%s"] * len(CURRENT_STATE_COLUMNS))}

)

ON CONFLICT (flight_identity)

DO UPDATE SET

    {_state_assignments},

    state_updated_at = NOW()

WHERE

    (
        EXCLUDED.source_observed_at,
        EXCLUDED.event_id
    )

    >

    (
        aeropulse_flight_current_state.source_observed_at,
        aeropulse_flight_current_state.event_id
    );
"""


# =====================================================================
# 8. SQL: INSERT ALERTS
# =====================================================================

ALERT_INSERT_SQL = """
INSERT INTO aeropulse_flight_alerts (

    event_id,

    flight_identity,
    flight_iata,
    airline_name,

    alert_type,
    severity,
    alert_message,

    source_observed_at,
    detected_at

)

VALUES (

    %s, %s, %s, %s,
    %s, %s, %s,
    %s, %s

)

ON CONFLICT (event_id, alert_type) DO NOTHING;
"""


# =====================================================================
# 9. SQL: STORE INVALID MESSAGES
# =====================================================================

ERROR_INSERT_SQL = """
INSERT INTO aeropulse_ingestion_errors (

    kafka_topic,
    kafka_partition,
    kafka_offset,

    kafka_key,
    raw_payload,

    error_type,
    error_message

)

VALUES (

    %s, %s, %s,
    %s, %s, %s, %s

)

ON CONFLICT (

    kafka_topic,
    kafka_partition,
    kafka_offset

)

DO NOTHING;
"""


# =====================================================================
# 10. CUSTOM VALIDATION EXCEPTION
# =====================================================================

class InvalidFlightEvent(ValueError):
    """Raised when a Kafka message is not a valid flight event."""


# =====================================================================
# 11. TEXT VALIDATION
# =====================================================================

def _parse_text(value, field_name):
    """Normalize optional text fields."""

    if value is None:
        return None

    if isinstance(value, (dict, list)):
        raise InvalidFlightEvent(
            f"{field_name} must be a scalar value."
        )

    result = str(value).strip()

    if not result or result.lower() in {

        "none",
        "null",
        "n/a",
        "empty",

    }:
        return None

    return result


# =====================================================================
# 12. TIMESTAMP VALIDATION
# =====================================================================

def _parse_timestamp(value, field_name):
    """Convert ISO-8601 timestamps into timezone-aware UTC values."""

    if value is None or value == "":
        return None

    try:

        parsed = datetime.fromisoformat(

            str(value).replace("Z", "+00:00")

        )

        if parsed.tzinfo is None:

            parsed = parsed.replace(
                tzinfo=timezone.utc
            )

        return parsed.astimezone(timezone.utc)

    except (TypeError, ValueError) as exc:

        raise InvalidFlightEvent(

            f"Invalid timestamp in {field_name}: {value!r}"

        ) from exc


# =====================================================================
# 13. DATE VALIDATION
# =====================================================================

def _parse_date(value, field_name):
    """Convert a YYYY-MM-DD string into a date."""

    if value is None or value == "":
        return None

    try:

        return date.fromisoformat(
            str(value)
        )

    except (TypeError, ValueError) as exc:

        raise InvalidFlightEvent(

            f"Invalid date in {field_name}: {value!r}"

        ) from exc


# =====================================================================
# 14. FLOAT VALIDATION
# =====================================================================

def _parse_float(value, field_name):
    """Convert a numeric field into a finite float."""

    if value is None or value == "":
        return None

    if isinstance(value, bool):

        raise InvalidFlightEvent(
            f"{field_name} cannot be a Boolean."
        )

    try:

        result = float(value)

        if not math.isfinite(result):

            raise ValueError(
                "Non-finite numeric value"
            )

        return result

    except (TypeError, ValueError) as exc:

        raise InvalidFlightEvent(

            f"Invalid numeric value in {field_name}: {value!r}"

        ) from exc


# =====================================================================
# 15. INTEGER VALIDATION
# =====================================================================

def _parse_integer(value, field_name):
    """Convert an integer-like value without silently truncating it."""

    if value is None or value == "":
        return None

    if isinstance(value, bool):

        raise InvalidFlightEvent(
            f"{field_name} cannot be a Boolean."
        )

    try:

        numeric = float(value)

        if (
            not math.isfinite(numeric)
            or not numeric.is_integer()
        ):

            raise ValueError(
                "Expected a finite integer"
            )

        return int(numeric)

    except (TypeError, ValueError) as exc:

        raise InvalidFlightEvent(

            f"Invalid integer in {field_name}: {value!r}"

        ) from exc


# =====================================================================
# 16. BOOLEAN VALIDATION
# =====================================================================

def _parse_boolean(value, field_name):
    """Normalize JSON Boolean values."""

    if value is None:
        return None

    if isinstance(value, bool):
        return value

    if isinstance(value, str):

        normalized = value.strip().lower()

        if normalized in {
            "true",
            "1",
            "yes",
        }:

            return True

        if normalized in {
            "false",
            "0",
            "no",
        }:

            return False

    raise InvalidFlightEvent(

        f"Invalid Boolean value in {field_name}: {value!r}"

    )


# =====================================================================
# 17. JSON CONSTANT VALIDATION
# =====================================================================

def _reject_json_constant(value):
    """Reject NaN and Infinity in non-standard JSON."""

    raise InvalidFlightEvent(

        f"Invalid JSON numeric constant: {value}"

    )


# =====================================================================
# 18. NORMALIZE FLIGHT EVENT
# =====================================================================

def build_event_record(event):
    """
    Validate and convert one enriched flight event.

    This function does not connect to Kafka or PostgreSQL.
    """

    if not isinstance(event, dict):

        raise InvalidFlightEvent(
            "Kafka JSON value must be an object."
        )

    record = {}

    # -------------------------------------------------------------
    # Text fields
    # -------------------------------------------------------------

    for field in TEXT_FIELDS:

        record[field] = _parse_text(
            event.get(field),
            field,
        )

    # -------------------------------------------------------------
    # Timestamp fields
    # -------------------------------------------------------------

    for field in TIMESTAMP_FIELDS:

        record[field] = _parse_timestamp(
            event.get(field),
            field,
        )

    # -------------------------------------------------------------
    # Floating-point fields
    # -------------------------------------------------------------

    for field in FLOAT_FIELDS:

        record[field] = _parse_float(
            event.get(field),
            field,
        )

    # -------------------------------------------------------------
    # Integer fields
    # -------------------------------------------------------------

    for field in INTEGER_FIELDS:

        record[field] = _parse_integer(
            event.get(field),
            field,
        )

    # -------------------------------------------------------------
    # Boolean fields
    # -------------------------------------------------------------

    for field in BOOLEAN_FIELDS:

        record[field] = _parse_boolean(
            event.get(field),
            field,
        )

    # -------------------------------------------------------------
    # Flight date
    # -------------------------------------------------------------

    record["flight_date"] = _parse_date(

        event.get("flight_date"),

        "flight_date",

    )

    # -------------------------------------------------------------
    # Required identity fields
    # -------------------------------------------------------------

    required_fields = (

        "event_id",
        "flight_identity",
        "source",
        "data_mode",

    )

    for field in required_fields:

        if not record.get(field):

            raise InvalidFlightEvent(

                f"Required field is missing: {field}"

            )

    # -------------------------------------------------------------
    # Flight key fallback
    # -------------------------------------------------------------

    if not record.get("flight_key"):

        record["flight_key"] = record["flight_identity"]

    # -------------------------------------------------------------
    # Observation-time quality
    # -------------------------------------------------------------

    if record["source_observation_time_known"] is None:

        record["source_observation_time_known"] = (

            record["source_observed_at"] is not None

        )

    # -------------------------------------------------------------
    # Position availability
    # -------------------------------------------------------------

    if record["has_position"] is None:

        record["has_position"] = (

            record["latitude"] is not None

            and record["longitude"] is not None

        )

    # -------------------------------------------------------------
    # Provenance flags
    # -------------------------------------------------------------

    if record["is_cache_replay"] is None:

        record["is_cache_replay"] = (

            record["data_mode"] == "cache_replay"

        )

    if record["is_fresh_api_snapshot"] is None:

        record["is_fresh_api_snapshot"] = (

            record["data_mode"] == "api_snapshot"

        )

    # -------------------------------------------------------------
    # BLR route fallback
    # -------------------------------------------------------------

    if record["is_blr_route"] is None:

        record["is_blr_route"] = (

            record["dep_iata"] == "BLR"

            or record["arr_iata"] == "BLR"

        )

    # -------------------------------------------------------------
    # Quality flags
    # -------------------------------------------------------------

    flags = event.get("quality_flags", [])

    if flags is None:
        flags = []

    if not isinstance(flags, list):

        raise InvalidFlightEvent(
            "quality_flags must be a JSON array."
        )

    record["quality_flags"] = []

    for flag in flags:

        parsed_flag = _parse_text(
            flag,
            "quality_flags",
        )

        if parsed_flag:

            record["quality_flags"].append(
                parsed_flag
            )

    return record


# =====================================================================
# 19. BUILD CURRENT STATE ROW
# =====================================================================

def build_current_state_row(record):
    """
    Build the PostgreSQL current-state row.

    Records without a source observation timestamp cannot be safely
    ordered chronologically, so they are excluded from current state.

    They remain available in the immutable event history.
    """

    if record["source_observed_at"] is None:

        return None

    return tuple(

        record.get(column)

        for column in CURRENT_STATE_COLUMNS

    )


# =====================================================================
# 20. GENERATE FLIGHT ALERTS
# =====================================================================

def derive_alerts(record):
    """Generate alert candidates from enriched flight events."""

    alerts = []

    detected_at = (

        record["processed_at"]

        or record["source_observed_at"]

        or datetime.now(timezone.utc)

    )

    common = {

        "event_id": record["event_id"],

        "flight_identity": record["flight_identity"],

        "flight_iata": record["flight_iata"],

        "airline_name": record["airline_name"],

        "source_observed_at": record["source_observed_at"],

        "detected_at": detected_at,

    }

    # -------------------------------------------------------------
    # HIGH DELAY ALERT
    # -------------------------------------------------------------

    if record["delay_status"] == "HIGH_DELAY":

        departure_delay = record["dep_delay"]

        arrival_delay = record["arr_delay"]

        message = (

            "Flink classified this flight as HIGH_DELAY. "

            f"Departure delay: {departure_delay}; "

            f"arrival delay: {arrival_delay} minutes."

        )

        alerts.append({

            **common,

            "alert_type": "HIGH_DELAY",

            "severity": "HIGH",

            "alert_message": message,

        })

    # -------------------------------------------------------------
    # TELEMETRY ANOMALY ALERT
    # -------------------------------------------------------------

    anomaly = record["telemetry_anomaly"]

    if anomaly and anomaly != "NONE_DETECTED":

        alerts.append({

            **common,

            "alert_type": "TELEMETRY_ANOMALY",

            "severity": "WARNING",

            "alert_message": (

                f"Flink detected a telemetry anomaly: {anomaly}."

            ),

        })

    return alerts


# =====================================================================
# 21. STORE INVALID KAFKA MESSAGE
# =====================================================================

def store_ingestion_error(
    connection,
    message,
    raw_payload,
    error,
):
    """
    Store an invalid message in the ingestion error table.

    This transaction must succeed before its Kafka offset is committed.
    """

    kafka_key = None

    if message.key is not None:

        kafka_key = message.key.decode(
            "utf-8",
            errors="replace",
        )

    with connection:

        with connection.cursor() as cursor:

            cursor.execute(

                ERROR_INSERT_SQL,

                (

                    message.topic,
                    message.partition,
                    message.offset,

                    kafka_key,
                    raw_payload,

                    type(error).__name__,
                    str(error)[:4000],

                ),

            )


# =====================================================================
# 22. PROCESS ONE KAFKA MESSAGE
# =====================================================================

def process_message(connection, message):
    """
    Process one enriched Kafka message.

    Returns:
        INSERTED
        DUPLICATE
        REJECTED

    PostgreSQL event, current state, and alerts are written in
    a single database transaction.
    """

    raw_bytes = message.value or b""

    # -------------------------------------------------------------
    # Decode message
    # -------------------------------------------------------------

    try:

        raw_payload = raw_bytes.decode("utf-8")

    except UnicodeDecodeError as exc:

        raw_payload = raw_bytes.decode(

            "utf-8",

            errors="replace",

        )

        store_ingestion_error(

            connection,
            message,
            raw_payload,
            exc,

        )

        logger.error(

            "Rejected invalid UTF-8 message at %s:%s:%s",

            message.topic,
            message.partition,
            message.offset,

        )

        return "REJECTED"

    # -------------------------------------------------------------
    # Parse and validate JSON
    # -------------------------------------------------------------

    try:

        payload = json.loads(

            raw_payload,

            parse_constant=_reject_json_constant,

        )

        record = build_event_record(payload)

    except (

        json.JSONDecodeError,
        InvalidFlightEvent,

    ) as exc:

        store_ingestion_error(

            connection,
            message,
            raw_payload,
            exc,

        )

        logger.error(

            "Rejected invalid event at %s:%s:%s: %s",

            message.topic,
            message.partition,
            message.offset,
            exc,

        )

        return "REJECTED"

    # -------------------------------------------------------------
    # Begin PostgreSQL transaction
    # -------------------------------------------------------------

    with connection:

        with connection.cursor() as cursor:

            # -----------------------------------------------------
            # A. Insert immutable event
            # -----------------------------------------------------

            event_parameters = [

                record.get(column)

                for column in EVENT_COLUMNS

            ]

            event_parameters.extend([

                message.topic,
                message.partition,
                message.offset,

                Json(

                    payload,

                    dumps=lambda value: json.dumps(

                        value,

                        ensure_ascii=False,

                        allow_nan=False,

                    ),

                ),

            ])

            cursor.execute(

                EVENT_INSERT_SQL,

                event_parameters,

            )

            inserted = cursor.rowcount == 1

            # -----------------------------------------------------
            # B. Update current flight state
            # -----------------------------------------------------

            current_state_row = build_current_state_row(
                record
            )

            if current_state_row is not None:

                cursor.execute(

                    CURRENT_STATE_UPSERT_SQL,

                    current_state_row,

                )

            # -----------------------------------------------------
            # C. Insert deduplicated alerts
            # -----------------------------------------------------

            alerts = derive_alerts(record)

            for alert in alerts:

                cursor.execute(

                    ALERT_INSERT_SQL,

                    (

                        alert["event_id"],

                        alert["flight_identity"],
                        alert["flight_iata"],
                        alert["airline_name"],

                        alert["alert_type"],
                        alert["severity"],
                        alert["alert_message"],

                        alert["source_observed_at"],
                        alert["detected_at"],

                    ),

                )

    # -------------------------------------------------------------
    # Database transaction has committed successfully.
    # -------------------------------------------------------------

    if inserted:

        return "INSERTED"

    return "DUPLICATE"


# =====================================================================
# 23. BUILD KAFKA CONSUMER
# =====================================================================

def build_consumer():
    """Create a Kafka consumer with manual offset commits."""

    brokers = [

        broker.strip()

        for broker in KAFKA_BROKER.split(",")

        if broker.strip()

    ]

    if not brokers:

        raise RuntimeError(

            "No Kafka bootstrap servers are configured."

        )

    consumer = KafkaConsumer(

        bootstrap_servers=brokers,

        group_id=CONSUMER_GROUP,

        enable_auto_commit=False,

        auto_offset_reset="earliest",

        max_poll_records=1,

        session_timeout_ms=10000,

        heartbeat_interval_ms=3000,

        max_poll_interval_ms=300000,

        client_id=CONSUMER_CLIENT_ID,

        value_deserializer=None,

    )

    consumer.subscribe([
        KAFKA_TOPIC_ENRICHED
    ])

    return consumer


# =====================================================================
# 24. COMMIT KAFKA OFFSET
# =====================================================================

def commit_message_offset(consumer, message):
    """
    Commit the next Kafka offset for the processed message.

    kafka-python 2.3.x requires:

        OffsetAndMetadata(
            offset,
            metadata,
            leader_epoch
        )

    The leader epoch is obtained from the consumed record.
    If unavailable, -1 is used to represent an unknown epoch.
    """

    leader_epoch = getattr(
        message,
        "leader_epoch",
        -1,
    )

    if leader_epoch is None:

        leader_epoch = -1

    topic_partition = TopicPartition(

        message.topic,

        message.partition,

    )

    offset_metadata = OffsetAndMetadata(

        message.offset + 1,

        "",

        leader_epoch,

    )

    consumer.commit({

        topic_partition: offset_metadata

    })


# =====================================================================
# 25. RUN KAFKA-TO-POSTGRESQL PIPELINE
# =====================================================================

def run(
    max_messages=0,
    poll_timeout_ms=1000,
):
    """
    Start the PostgreSQL sink.

    max_messages:
        0 = continuous processing.
        Positive number = stop after that many messages
        have been processed and their offsets committed.
    """

    validate_postgres_config()

    logger.info(
        "Connecting to PostgreSQL..."
    )

    connection = psycopg2.connect(
        **POSTGRES_CONFIG
    )

    consumer = None

    inserted_count = 0
    duplicate_count = 0
    rejected_count = 0
    processed_count = 0

    try:

        consumer = build_consumer()

        logger.info("=" * 65)

        logger.info(
            "AEROPULSE POSTGRESQL SINK STARTED"
        )

        logger.info(
            "Kafka topic: %s",
            KAFKA_TOPIC_ENRICHED,
        )

        logger.info(
            "Consumer group: %s",
            CONSUMER_GROUP,
        )

        logger.info(
            "Auto commit: disabled"
        )

        logger.info(
            "Database: %s",
            POSTGRES_CONFIG["dbname"],
        )

        logger.info(
            "Database user: %s",
            POSTGRES_CONFIG["user"],
        )

        logger.info("=" * 65)

        # ---------------------------------------------------------
        # CONSUMER LOOP
        # ---------------------------------------------------------

        while True:

            polled = consumer.poll(

                timeout_ms=poll_timeout_ms,

                max_records=1,

            )

            messages = [

                message

                for records in polled.values()

                for message in records

            ]

            if not messages:

                continue

            # With max_poll_records=1, one record is processed
            # and committed at a time.

            message = messages[0]

            # -----------------------------------------------------
            # A. Persist the message in PostgreSQL
            # -----------------------------------------------------

            result = process_message(

                connection,

                message,

            )

            # -----------------------------------------------------
            # B. Commit Kafka offset AFTER database commit
            # -----------------------------------------------------

            commit_message_offset(

                consumer,

                message,

            )

            # -----------------------------------------------------
            # C. Update processing counters
            # -----------------------------------------------------

            if result == "INSERTED":

                inserted_count += 1

            elif result == "DUPLICATE":

                duplicate_count += 1

            elif result == "REJECTED":

                rejected_count += 1

            processed_count += 1

            # -----------------------------------------------------
            # D. Processing log
            # -----------------------------------------------------

            kafka_key = (

                message.key.decode(

                    "utf-8",

                    errors="replace",

                )

                if message.key

                else "no-key"

            )

            logger.info(

                "[%s] topic=%s partition=%s offset=%s key=%s",

                result,

                message.topic,

                message.partition,

                message.offset,

                kafka_key,

            )

            # -----------------------------------------------------
            # E. Respect maximum message limit
            # -----------------------------------------------------

            if (

                max_messages > 0

                and processed_count >= max_messages

            ):

                logger.info(
                    "Requested message limit reached."
                )

                break

    finally:

        # ---------------------------------------------------------
        # Close resources
        # ---------------------------------------------------------

        if consumer is not None:

            consumer.close()

        connection.close()

        # ---------------------------------------------------------
        # Processing summary
        # ---------------------------------------------------------

        logger.info("=" * 65)

        logger.info(
            "AEROPULSE POSTGRESQL SINK SUMMARY"
        )

        logger.info(
            "Processed: %d",
            processed_count,
        )

        logger.info(
            "Inserted: %d",
            inserted_count,
        )

        logger.info(
            "Duplicates: %d",
            duplicate_count,
        )

        logger.info(
            "Rejected: %d",
            rejected_count,
        )

        logger.info("=" * 65)


# =====================================================================
# 26. COMMAND-LINE INTERFACE
# =====================================================================

def main():

    parser = argparse.ArgumentParser(

        description=(
            "AeroPulse Kafka-to-PostgreSQL persistence sink."
        )

    )

    parser.add_argument(

        "--max-messages",

        type=int,

        default=0,

        help=(

            "Maximum number of messages to process. "

            "Use 0 for continuous processing."

        ),

    )

    parser.add_argument(

        "--poll-timeout-ms",

        type=int,

        default=1000,

        help=(
            "Kafka polling timeout in milliseconds."
        ),

    )

    args = parser.parse_args()

    if args.max_messages < 0:

        parser.error(
            "--max-messages cannot be negative."
        )

    if args.poll_timeout_ms < 100:

        parser.error(
            "--poll-timeout-ms must be at least 100."
        )

    run(

        max_messages=args.max_messages,

        poll_timeout_ms=args.poll_timeout_ms,

    )


# =====================================================================
# 27. ENTRY POINT
# =====================================================================

if __name__ == "__main__":

    try:

        main()

    except KeyboardInterrupt:

        logger.warning(
            "AeroPulse PostgreSQL sink stopped by user."
        )

    except Exception:

        logger.exception(
            "AeroPulse PostgreSQL sink failed."
        )

        raise