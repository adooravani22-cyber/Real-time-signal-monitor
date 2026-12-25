"""Unit tests for data models and JSON validation."""

import unittest

from src.models import SensorReading, ValidationError


class TestSensorReading(unittest.TestCase):
    def test_valid_round_trip_json(self) -> None:
        reading = SensorReading("TEMP_01", "2026-12-24T12:00:00+00:00", 24.5)
        line = reading.to_json_line()
        parsed = SensorReading.from_json_line(line)
        self.assertEqual(parsed, reading)

    def test_malformed_json_raises_validation_error(self) -> None:
        with self.assertRaises(ValidationError):
            SensorReading.from_json_line("{not valid json")

    def test_missing_fields_raises_validation_error(self) -> None:
        with self.assertRaises(ValidationError):
            SensorReading.from_json_line('{"sensor_id": "TEMP_01"}')

    def test_invalid_timestamp_raises_validation_error(self) -> None:
        with self.assertRaises(ValidationError):
            SensorReading("TEMP_01", "not-a-timestamp", 20.0)

    def test_boolean_value_raises_validation_error(self) -> None:
        with self.assertRaises(ValidationError):
            SensorReading.from_json_line(
                '{"sensor_id": "TEMP_01", "timestamp": "2026-12-24T12:00:00+00:00", "value": true}'
            )


if __name__ == "__main__":
    unittest.main()
