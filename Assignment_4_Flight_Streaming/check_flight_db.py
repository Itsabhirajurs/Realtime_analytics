"""Inspect AeroPulse PostgreSQL event, state, alert and error tables."""

import logging

import psycopg2
from psycopg2.extras import RealDictCursor

from config import POSTGRES_CONFIG, validate_postgres_config


logging.basicConfig(
    level=logging.INFO,
    format="%(levelname)s | %(message)s",
)

logger = logging.getLogger("aeropulse.database_check")


def main():

    validate_postgres_config()

    connection = psycopg2.connect(**POSTGRES_CONFIG)

    try:

        with connection.cursor(
            cursor_factory=RealDictCursor
        ) as cursor:

            print("\n" + "=" * 75)
            print("AEROPULSE POSTGRESQL FLIGHT ANALYTICS")
            print("=" * 75)

            # -----------------------------------------------------
            # 1. EVENT COUNTS
            # -----------------------------------------------------

            cursor.execute("""
                SELECT

                    COUNT(*) AS total_events,

                    COUNT(DISTINCT flight_identity)
                        AS unique_flights,

                    COUNT(*) FILTER (
                        WHERE has_position = TRUE
                    ) AS events_with_position,

                    COUNT(*) FILTER (
                        WHERE is_blr_route = TRUE
                    ) AS blr_route_events

                FROM aeropulse_flight_events;
            """)

            summary = cursor.fetchone()

            print("\nEVENT SUMMARY")
            print("-" * 75)

            for key, value in summary.items():
                print(f"{key:<30}: {value}")

            # -----------------------------------------------------
            # 2. DATA MODE DISTRIBUTION
            # -----------------------------------------------------

            cursor.execute("""
                SELECT
                    data_mode,
                    COUNT(*) AS event_count,
                    COUNT(DISTINCT flight_identity) AS unique_flights
                FROM aeropulse_flight_events
                GROUP BY data_mode
                ORDER BY event_count DESC;
            """)

            print("\nDATA MODE DISTRIBUTION")
            print("-" * 75)

            for row in cursor.fetchall():
                print(
                    f"{row['data_mode']:<20} "
                    f"events={row['event_count']:<8} "
                    f"flights={row['unique_flights']}"
                )

            # -----------------------------------------------------
            # 3. FLIGHT PHASE DISTRIBUTION
            # -----------------------------------------------------

            cursor.execute("""
                SELECT
                    flight_phase,
                    COUNT(*) AS event_count
                FROM aeropulse_flight_events
                GROUP BY flight_phase
                ORDER BY event_count DESC;
            """)

            print("\nFLIGHT PHASE DISTRIBUTION")
            print("-" * 75)

            for row in cursor.fetchall():
                print(
                    f"{str(row['flight_phase']):<30} "
                    f"{row['event_count']}"
                )

            # -----------------------------------------------------
            # 4. DELAY DISTRIBUTION
            # -----------------------------------------------------

            cursor.execute("""
                SELECT
                    delay_status,
                    COUNT(*) AS event_count
                FROM aeropulse_flight_events
                GROUP BY delay_status
                ORDER BY event_count DESC;
            """)

            print("\nDELAY CLASSIFICATION")
            print("-" * 75)

            for row in cursor.fetchall():
                print(
                    f"{str(row['delay_status']):<30} "
                    f"{row['event_count']}"
                )

            # -----------------------------------------------------
            # 5. CURRENT STATE
            # -----------------------------------------------------

            cursor.execute("""
                SELECT COUNT(*) AS current_flight_count
                FROM aeropulse_flight_current_state;
            """)

            current_count = cursor.fetchone()["current_flight_count"]

            print("\nCURRENT FLIGHT STATE")
            print("-" * 75)
            print(f"Flights with source observation times: {current_count}")

            # -----------------------------------------------------
            # 6. RECENT EVENTS
            # -----------------------------------------------------

            cursor.execute("""
                SELECT

                    flight_iata,
                    airline_name,

                    dep_iata,
                    arr_iata,

                    dep_delay,
                    arr_delay,

                    delay_status,
                    flight_phase,

                    data_mode,
                    source_observed_at

                FROM aeropulse_flight_events

                ORDER BY processed_at DESC NULLS LAST

                LIMIT 10;
            """)

            print("\nRECENT FLIGHT EVENTS")
            print("-" * 75)

            for row in cursor.fetchall():

                flight = row["flight_iata"] or "UNKNOWN"
                airline = row["airline_name"] or "UNKNOWN"

                route = (
                    f"{row['dep_iata'] or '?'}"
                    f" -> "
                    f"{row['arr_iata'] or '?'}"
                )

                print(
                    f"{flight:<12} | "
                    f"{airline[:18]:<18} | "
                    f"{route:<12} | "
                    f"{str(row['delay_status']):<16} | "
                    f"{str(row['flight_phase']):<25} | "
                    f"{row['data_mode']}"
                )

            # -----------------------------------------------------
            # 7. ALERTS
            # -----------------------------------------------------

            cursor.execute("""
                SELECT

                    alert_id,
                    flight_iata,
                    alert_type,
                    severity,
                    alert_message,
                    detected_at

                FROM aeropulse_flight_alerts

                ORDER BY detected_at DESC

                LIMIT 10;
            """)

            alerts = cursor.fetchall()

            print("\nRECENT ALERTS")
            print("-" * 75)

            if not alerts:
                print("No alerts stored.")

            for alert in alerts:

                print(
                    f"[{alert['severity']}] "
                    f"{alert['flight_iata'] or 'UNKNOWN'} | "
                    f"{alert['alert_type']} | "
                    f"{alert['alert_message']}"
                )

            # -----------------------------------------------------
            # 8. INVALID MESSAGES
            # -----------------------------------------------------

            cursor.execute("""
                SELECT COUNT(*) AS rejected_messages
                FROM aeropulse_ingestion_errors;
            """)

            rejected = cursor.fetchone()["rejected_messages"]

            print("\nINGESTION HEALTH")
            print("-" * 75)
            print(f"Rejected messages: {rejected}")

            print("\n" + "=" * 75)
            print("DATABASE INSPECTION COMPLETE")
            print("=" * 75)

    finally:
        connection.close()


if __name__ == "__main__":
    main()