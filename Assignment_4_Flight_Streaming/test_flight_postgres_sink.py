"""Unit tests for AeroPulse PostgreSQL sink validation and logic."""

import unittest

from flight_postgres_sink import (
    InvalidFlightEvent,
    build_current_state_row,
    build_event_record,
    derive_alerts,
)


class FlightPostgresSinkTests(unittest.TestCase):

    def sample_event(self):

        return {

            "event_id": "a" * 64,
            "flight_identity": "TEST123",

            "flight_key": "ABC123",

            "source": "aviationstack",
            "data_mode": "cache_replay",

            "is_cache_replay": True,
            "is_fresh_api_snapshot": False,

            "source_snapshot_at": None,
            "source_observed_at": "2026-10-24T05:34:17Z",
            "ingested_at": "2026-11-17T11:30:00Z",

            "flight_iata": "TEST123",
            "flight_number": "123",
            "flight_icao": "TST123",

            "airline_name": "Test Airlines",

            "dep_iata": "BLR",
            "arr_iata": "DEL",

            "dep_delay": 35,
            "arr_delay": 10,

            "delay_status": "HIGH_DELAY",
            "delay_data_quality": "COMPLETE",

            "latitude": 13.1986,
            "longitude": 77.7066,

            "altitude_m": 8500,
            "speed_kmh": 800,

            "vertical_rate_source_units": 0,
            "heading_degrees": 180,

            "is_ground": False,

            "flight_date": "2026-10-24",

            "has_position": True,
            "source_observation_time_known": True,

            "flight_phase": "CRUISING",
            "telemetry_quality": "COMPLETE_TELEMETRY",
            "telemetry_anomaly": "NONE_DETECTED",

            "is_blr_route": True,

            "quality_flags": [],

            "processed_at": "2026-11-17T11:30:01Z",
        }

    def test_required_event_fields_are_preserved(self):

        record = build_event_record(self.sample_event())

        self.assertEqual(
            record["flight_identity"],
            "TEST123",
        )

        self.assertEqual(
            record["data_mode"],
            "cache_replay",
        )

        self.assertTrue(record["is_cache_replay"])

    def test_timestamps_are_normalized_to_utc(self):

        record = build_event_record(self.sample_event())

        timestamp = record["source_observed_at"]

        self.assertIsNotNone(timestamp)
        self.assertEqual(timestamp.utcoffset().total_seconds(), 0)

    def test_missing_source_observation_is_not_current_state(self):

        event = self.sample_event()

        event["source_observed_at"] = None
        event["source_observation_time_known"] = False

        record = build_event_record(event)

        self.assertIsNone(
            build_current_state_row(record)
        )

    def test_observed_event_can_update_current_state(self):

        record = build_event_record(self.sample_event())

        state_row = build_current_state_row(record)

        self.assertIsNotNone(state_row)
        self.assertEqual(
            len(state_row),
            36,
        )

    def test_high_delay_generates_alert(self):

        record = build_event_record(self.sample_event())

        alerts = derive_alerts(record)

        self.assertTrue(
            any(
                alert["alert_type"] == "HIGH_DELAY"
                for alert in alerts
            )
        )

    def test_telemetry_anomaly_generates_alert(self):

        event = self.sample_event()

        event["telemetry_anomaly"] = "INVALID_LATITUDE"

        record = build_event_record(event)

        alerts = derive_alerts(record)

        self.assertTrue(
            any(
                alert["alert_type"] == "TELEMETRY_ANOMALY"
                for alert in alerts
            )
        )

    def test_no_alert_for_normal_event(self):

        event = self.sample_event()

        event["delay_status"] = "ON_TIME"
        event["dep_delay"] = 0
        event["arr_delay"] = 0
        event["telemetry_anomaly"] = "NONE_DETECTED"

        record = build_event_record(event)

        self.assertEqual(
            derive_alerts(record),
            [],
        )

    def test_missing_identity_is_rejected(self):

        event = self.sample_event()

        event["flight_identity"] = None

        with self.assertRaises(InvalidFlightEvent):
            build_event_record(event)

    def test_invalid_timestamp_is_rejected(self):

        event = self.sample_event()

        event["source_observed_at"] = "not-a-timestamp"

        with self.assertRaises(InvalidFlightEvent):
            build_event_record(event)

    def test_non_finite_numeric_value_is_rejected(self):

        event = self.sample_event()

        event["latitude"] = float("inf")

        with self.assertRaises(InvalidFlightEvent):
            build_event_record(event)


if __name__ == "__main__":
    unittest.main()