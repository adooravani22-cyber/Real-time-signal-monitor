"""Unit and concurrency tests for MonitorController and thread-safe SQLite."""

import tempfile
import threading
import time
import unittest
from pathlib import Path

from src.controller import MonitorController, MonitorState
from src.database import SignalDatabase
from src.models import ProcessedReading


class TestMonitorController(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "test_controller.db"
        self.controller = MonitorController(db_path=self.db_path)

    def tearDown(self) -> None:
        self.controller.stop()
        self._tmpdir.cleanup()

    def test_start_and_stop_idempotency(self) -> None:
        self.assertEqual(self.controller.state, MonitorState.STOPPED)
        self.assertTrue(self.controller.start(mode="manual", port=0))
        self.assertEqual(self.controller.state, MonitorState.RUNNING)
        first_port = self.controller.get_metrics().port

        # Repeated start() must be a no-op and not spawn a duplicate TCP server
        self.assertFalse(self.controller.start(mode="manual", port=0))
        self.assertEqual(self.controller.get_metrics().port, first_port)

        self.assertTrue(self.controller.stop())
        self.assertEqual(self.controller.state, MonitorState.STOPPED)
        # Repeated stop() must be a no-op
        self.assertFalse(self.controller.stop())

    def test_manual_input_persistence_and_metrics(self) -> None:
        self.assertTrue(self.controller.start(mode="manual", port=0, lower_threshold=18.0, upper_threshold=32.0))
        self.controller.send_manual_reading("25.0")
        self.controller.send_manual_reading("40.0")

        with self.assertRaises(ValueError):
            self.controller.send_manual_reading("nan")
        with self.assertRaises(ValueError):
            self.controller.send_manual_reading("abc")

        deadline = time.time() + 2.0
        while self.controller.get_metrics().readings_persisted < 2 and time.time() < deadline:
            time.sleep(0.05)

        metrics = self.controller.get_metrics()
        self.assertEqual(metrics.readings_received, 2)
        self.assertEqual(metrics.readings_processed, 2)
        self.assertEqual(metrics.readings_persisted, 2)
        self.assertEqual(metrics.alerts_detected, 1)
        self.assertEqual(metrics.alerts_persisted, 1)
        self.assertEqual(metrics.db_errors, 0)

        readings = self.controller.fetch_recent_readings(limit=10, sensor_id="MANUAL_01")
        self.assertEqual(len(readings), 2)
        self.assertEqual(readings[0].raw_value, 25.0)
        self.assertEqual(readings[1].raw_value, 40.0)

    def test_concurrent_manual_submissions(self) -> None:
        self.assertTrue(self.controller.start(mode="manual", port=0))

        def worker(start_val: int) -> None:
            for i in range(5):
                self.controller.send_manual_reading(str(start_val + i))

        threads = [threading.Thread(target=worker, args=(idx * 10,)) for idx in range(3)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=2.0)

        deadline = time.time() + 3.0
        while self.controller.get_metrics().readings_persisted < 15 and time.time() < deadline:
            time.sleep(0.05)

        self.assertEqual(self.controller.get_metrics().readings_persisted, 15)

    def test_both_mode_simultaneous_operation(self) -> None:
        self.assertTrue(self.controller.start(mode="both", port=0, interval=0.05))
        self.controller.send_manual_reading("22.5")

        deadline = time.time() + 2.0
        while len(self.controller.fetch_recent_readings(limit=50, sensor_id="TEMP_01")) < 2 and time.time() < deadline:
            time.sleep(0.05)

        self.controller.stop()
        manual_rows = self.controller.fetch_recent_readings(limit=50, sensor_id="MANUAL_01")
        auto_rows = self.controller.fetch_recent_readings(limit=50, sensor_id="TEMP_01")
        self.assertGreaterEqual(len(manual_rows), 1)
        self.assertGreaterEqual(len(auto_rows), 2)

    def test_sqlite_concurrent_reads_and_writes(self) -> None:
        db = SignalDatabase(self.db_path)
        errors: list[Exception] = []

        def writer() -> None:
            try:
                for i in range(30):
                    db.insert_reading(ProcessedReading("TEMP_01", f"2026-12-24T12:00:{i:02d}+00:00", float(i), float(i)))
            except Exception as exc:
                errors.append(exc)

        def reader() -> None:
            try:
                for _ in range(30):
                    db.fetch_recent_readings(limit=10, sensor_id="TEMP_01")
            except Exception as exc:
                errors.append(exc)

        wt = threading.Thread(target=writer)
        rt = threading.Thread(target=reader)
        wt.start()
        rt.start()
        wt.join(timeout=3.0)
        rt.join(timeout=3.0)
        db.close()

        self.assertEqual(errors, [])


if __name__ == "__main__":
    unittest.main()
