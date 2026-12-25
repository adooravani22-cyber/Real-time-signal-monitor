"""Unit tests for AlertDetector."""

import unittest

from src.alert_detector import AlertDetector
from src.models import SensorReading


class TestAlertDetector(unittest.TestCase):
    def setUp(self) -> None:
        self.detector = AlertDetector(lower_threshold=18.0, upper_threshold=32.0)

    def test_normal_reading_returns_none(self) -> None:
        reading = SensorReading("TEMP_01", "2026-12-24T12:00:00+00:00", 25.0)
        self.assertIsNone(self.detector.check(reading))

    def test_high_threshold_alert(self) -> None:
        reading = SensorReading("TEMP_01", "2026-12-24T12:00:00+00:00", 35.0)
        alert = self.detector.check(reading)
        self.assertIsNotNone(alert)
        assert alert is not None
        self.assertEqual(alert.alert_type, "HIGH_THRESHOLD")
        self.assertEqual(alert.threshold, 32.0)

    def test_low_threshold_alert(self) -> None:
        reading = SensorReading("TEMP_01", "2026-12-24T12:00:00+00:00", 10.0)
        alert = self.detector.check(reading)
        self.assertIsNotNone(alert)
        assert alert is not None
        self.assertEqual(alert.alert_type, "LOW_THRESHOLD")
        self.assertEqual(alert.threshold, 18.0)

    def test_invalid_threshold_order_raises(self) -> None:
        with self.assertRaises(ValueError):
            AlertDetector(lower_threshold=30.0, upper_threshold=20.0)


if __name__ == "__main__":
    unittest.main()
