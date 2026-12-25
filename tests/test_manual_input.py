"""Unit and integration tests for manual sensor input and multi-client BOTH mode."""

import queue
import threading
import time
import unittest

from src.alert_detector import AlertDetector
from src.database import SignalDatabase
from src.manual_input import parse_manual_temperature, run_manual_input
from src.models import SensorReading, ValidationError
from src.network import TCPClient, TCPServer
from src.pipeline import SignalProcessor
from src.sensor_simulator import SensorSimulator


class TestManualInputValidation(unittest.TestCase):
    def test_valid_numbers(self) -> None:
        self.assertEqual(parse_manual_temperature("25.5"), 25.5)
        self.assertEqual(parse_manual_temperature("  -4.2 "), -4.2)
        self.assertEqual(parse_manual_temperature("10"), 10.0)

    def test_quit_command(self) -> None:
        self.assertIsNone(parse_manual_temperature("q"))
        self.assertIsNone(parse_manual_temperature(" Q "))

    def test_invalid_text_empty_nan_inf(self) -> None:
        for bad in ("abc", "", "   ", "nan", "NaN", "inf", "-inf", "infinity"):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    parse_manual_temperature(bad)

    def test_sensor_reading_rejects_nan_and_inf(self) -> None:
        with self.assertRaises(ValidationError):
            SensorReading("MANUAL_01", "2026-12-24T12:00:00+00:00", float("nan"))
        with self.assertRaises(ValidationError):
            SensorReading("MANUAL_01", "2026-12-24T12:00:00+00:00", float("inf"))


class TestManualAndBothModes(unittest.TestCase):
    def test_manual_mode_end_to_end(self) -> None:
        stop_event = threading.Event()
        reading_queue: queue.Queue[SensorReading] = queue.Queue(maxsize=20)
        db = SignalDatabase(":memory:")
        detector = AlertDetector(18.0, 32.0)

        server = TCPServer("127.0.0.1", 0, reading_queue, stop_event)
        server.start()
        processor = SignalProcessor(reading_queue, db, detector, window_size=2, stop_event=stop_event)

        server_thread = threading.Thread(target=server.serve_forever, daemon=True)
        proc_thread = threading.Thread(target=processor.run, daemon=True)
        server_thread.start()
        proc_thread.start()

        client = TCPClient("127.0.0.1", server.port)
        client.connect()

        inputs = iter(["25.5", "abc", "", "nan", "41.5", "10.0", "q"])
        outputs: list[str] = []
        sent = run_manual_input(
            client=client,
            stop_event=stop_event,
            sensor_id="MANUAL_01",
            input_func=lambda _prompt: next(inputs),
            output_func=outputs.append,
        )

        deadline = time.time() + 2.0
        while processor.processed_count < 3 and time.time() < deadline:
            time.sleep(0.05)

        stop_event.set()
        client.close()
        server.close()
        server_thread.join(timeout=2.0)
        proc_thread.join(timeout=2.0)

        self.assertEqual(sent, 3)
        readings = db.fetch_readings()
        alerts = db.fetch_alerts()
        self.assertEqual(len(readings), 3)
        self.assertTrue(all(r.sensor_id == "MANUAL_01" for r in readings))
        self.assertEqual([a.alert_type for a in alerts], ["HIGH_THRESHOLD", "LOW_THRESHOLD"])
        db.close()

    def test_both_mode_simultaneous_and_independent_filters(self) -> None:
        stop_event = threading.Event()
        reading_queue: queue.Queue[SensorReading] = queue.Queue(maxsize=50)
        db = SignalDatabase(":memory:")
        detector = AlertDetector(18.0, 32.0)

        server = TCPServer("127.0.0.1", 0, reading_queue, stop_event)
        server.start()
        processor = SignalProcessor(reading_queue, db, detector, window_size=3, stop_event=stop_event)

        server_thread = threading.Thread(target=server.serve_forever, daemon=True)
        proc_thread = threading.Thread(target=processor.run, daemon=True)
        server_thread.start()
        proc_thread.start()

        auto_client = TCPClient("127.0.0.1", server.port)
        manual_client = TCPClient("127.0.0.1", server.port)
        auto_client.connect()
        manual_client.connect()

        simulator = SensorSimulator(sensor_id="TEMP_01", sampling_interval=0.05, seed=42)
        sim_thread = threading.Thread(
            target=simulator.stream_to_client,
            args=(auto_client, stop_event, 3),
            daemon=True,
        )
        sim_thread.start()

        inputs = iter(["20.0", "30.0", "q"])
        run_manual_input(
            client=manual_client,
            stop_event=stop_event,
            sensor_id="MANUAL_01",
            input_func=lambda _prompt: next(inputs),
            output_func=lambda _msg: None,
        )

        sim_thread.join(timeout=2.0)
        deadline = time.time() + 2.0
        while processor.processed_count < 5 and time.time() < deadline:
            time.sleep(0.05)

        stop_event.set()
        manual_client.close()
        auto_client.close()
        server.close()
        server_thread.join(timeout=2.0)
        proc_thread.join(timeout=2.0)

        readings = db.fetch_readings()
        manual_readings = [r for r in readings if r.sensor_id == "MANUAL_01"]
        auto_readings = [r for r in readings if r.sensor_id == "TEMP_01"]

        self.assertEqual(len(manual_readings), 2)
        self.assertEqual(len(auto_readings), 3)
        # Independent moving average for MANUAL_01: 20.0 -> avg 20.0, then 30.0 -> avg 25.0
        self.assertAlmostEqual(manual_readings[0].filtered_value, 20.0)
        self.assertAlmostEqual(manual_readings[1].filtered_value, 25.0)
        db.close()


if __name__ == "__main__":
    unittest.main()
