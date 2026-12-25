"""Unit tests for SQLite SignalDatabase."""

import unittest

from src.database import SignalDatabase
from src.models import Alert, ProcessedReading


class TestSignalDatabase(unittest.TestCase):
    def setUp(self) -> None:
        self.db = SignalDatabase(":memory:")

    def tearDown(self) -> None:
        self.db.close()

    def test_insert_and_fetch_readings(self) -> None:
        reading = ProcessedReading("TEMP_01", "2026-12-24T12:00:00+00:00", 25.0, 24.5)
        self.db.insert_reading(reading)
        rows = self.db.fetch_readings()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0], reading)

    def test_insert_and_fetch_alerts(self) -> None:
        alert = Alert("TEMP_01", "2026-12-24T12:00:00+00:00", "HIGH_THRESHOLD", 40.0, 32.0)
        self.db.insert_alert(alert)
        rows = self.db.fetch_alerts()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0], alert)


if __name__ == "__main__":
    unittest.main()
