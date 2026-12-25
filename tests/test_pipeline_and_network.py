"""Integration tests for TCP communication, bounded queue, and SignalProcessor shutdown."""

import queue
import threading
import time
import unittest

from src.alert_detector import AlertDetector
from src.database import SignalDatabase
from src.models import SensorReading
from src.network import TCPClient, TCPServer
from src.pipeline import SignalProcessor


class TestPipelineAndNetwork(unittest.TestCase):
    def test_tcp_to_processor_and_clean_shutdown(self) -> None:
        stop_event = threading.Event()
        reading_queue: queue.Queue[SensorReading] = queue.Queue(maxsize=10)
        db = SignalDatabase(":memory:")
        detector = AlertDetector(18.0, 32.0)

        server = TCPServer("127.0.0.1", 0, reading_queue, stop_event)
        server.start()
        processor = SignalProcessor(reading_queue, db, detector, window_size=3, stop_event=stop_event)

        server_thread = threading.Thread(target=server.serve_forever, daemon=True)
        proc_thread = threading.Thread(target=processor.run, daemon=True)
        server_thread.start()
        proc_thread.start()

        client = TCPClient("127.0.0.1", server.port)
        client.connect()
        client.send_reading(SensorReading("TEMP_01", "2026-12-24T12:00:00+00:00", 25.0))
        client.send_reading(SensorReading("TEMP_01", "2026-12-24T12:00:01+00:00", 40.0))

        # Allow brief time for messages to traverse TCP and queue
        deadline = time.time() + 2.0
        while processor.processed_count < 2 and time.time() < deadline:
            time.sleep(0.05)

        stop_event.set()
        client.close()
        server.close()
        server_thread.join(timeout=2.0)
        proc_thread.join(timeout=2.0)

        self.assertEqual(processor.processed_count, 2)
        self.assertEqual(len(db.fetch_readings()), 2)
        self.assertEqual(len(db.fetch_alerts()), 1)
        db.close()

    def test_full_queue_drops_without_crashing(self) -> None:
        stop_event = threading.Event()
        small_queue: queue.Queue[SensorReading] = queue.Queue(maxsize=1)
        server = TCPServer("127.0.0.1", 0, small_queue, stop_event)

        line = SensorReading("TEMP_01", "2026-12-24T12:00:00+00:00", 25.0).to_json_line().strip()
        server._process_line(line)
        server._process_line(line)

        self.assertEqual(small_queue.qsize(), 1)
        self.assertEqual(server.dropped_count, 1)


if __name__ == "__main__":
    unittest.main()
