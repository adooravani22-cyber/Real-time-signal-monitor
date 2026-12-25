"""Tests for ordered 3-stage shutdown, queue draining, and concurrent TCP clients."""

import queue
import threading
import unittest

from src.alert_detector import AlertDetector
from src.database import SignalDatabase
from src.models import SensorReading
from src.network import TCPClient, TCPServer
from src.pipeline import SignalProcessor


class TestShutdownLifecycle(unittest.TestCase):
    def test_messages_sent_immediately_before_shutdown_are_persisted(self) -> None:
        server_stop_event = threading.Event()
        processor_stop_event = threading.Event()
        reading_queue: queue.Queue[SensorReading] = queue.Queue(maxsize=100)
        db = SignalDatabase(":memory:")
        detector = AlertDetector(18.0, 32.0)

        server = TCPServer("127.0.0.1", 0, reading_queue, server_stop_event)
        server.start()
        processor = SignalProcessor(reading_queue, db, detector, window_size=3, stop_event=processor_stop_event)

        server_thread = threading.Thread(target=server.serve_forever, daemon=True)
        proc_thread = threading.Thread(target=processor.run, daemon=True)
        server_thread.start()
        proc_thread.start()

        client = TCPClient("127.0.0.1", server.port)
        client.connect()
        total_sent = 15
        for i in range(total_sent):
            client.send_reading(SensorReading("TEMP_01", f"2026-12-24T12:00:{i:02d}+00:00", 20.0 + i))

        # Immediately shut down without sleeping:
        # 1. Close client (EOF)
        client.close()
        # 2. Stop server and wait for client handler to finish enqueueing
        server_stop_event.set()
        server.close(timeout=2.0)
        server_thread.join(timeout=2.0)
        # 3. Signal processor to drain and exit
        processor_stop_event.set()
        proc_thread.join(timeout=2.0)

        self.assertEqual(processor.processed_count, total_sent)
        self.assertEqual(len(db.fetch_readings()), total_sent)
        self.assertTrue(reading_queue.empty())
        db.close()

    def test_multiple_concurrent_clients_and_drain(self) -> None:
        server_stop_event = threading.Event()
        processor_stop_event = threading.Event()
        reading_queue: queue.Queue[SensorReading] = queue.Queue(maxsize=100)
        db = SignalDatabase(":memory:")
        detector = AlertDetector(18.0, 32.0)

        server = TCPServer("127.0.0.1", 0, reading_queue, server_stop_event)
        server.start()
        processor = SignalProcessor(reading_queue, db, detector, window_size=3, stop_event=processor_stop_event)

        server_thread = threading.Thread(target=server.serve_forever, daemon=True)
        proc_thread = threading.Thread(target=processor.run, daemon=True)
        server_thread.start()
        proc_thread.start()

        def send_batch(sensor_id: str, count: int) -> None:
            c = TCPClient("127.0.0.1", server.port)
            c.connect()
            for i in range(count):
                c.send_reading(SensorReading(sensor_id, f"2026-12-24T12:01:{i:02d}+00:00", 25.0))
            c.close()

        t1 = threading.Thread(target=send_batch, args=("TEMP_01", 10))
        t2 = threading.Thread(target=send_batch, args=("MANUAL_01", 10))
        t1.start()
        t2.start()
        t1.join(timeout=2.0)
        t2.join(timeout=2.0)

        server_stop_event.set()
        server.close(timeout=2.0)
        server_thread.join(timeout=2.0)

        processor_stop_event.set()
        proc_thread.join(timeout=2.0)

        readings = db.fetch_readings()
        self.assertEqual(len(readings), 20)
        self.assertEqual(sum(1 for r in readings if r.sensor_id == "TEMP_01"), 10)
        self.assertEqual(sum(1 for r in readings if r.sensor_id == "MANUAL_01"), 10)
        db.close()


if __name__ == "__main__":
    unittest.main()
