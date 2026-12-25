"""Thread-safe application controller for the Real-Time Signal Monitor."""

from __future__ import annotations

import logging
import queue
import threading
from dataclasses import dataclass
from enum import Enum
from pathlib import Path

from src.alert_detector import AlertDetector
from src.database import SignalDatabase
from src.manual_input import parse_manual_temperature
from src.models import Alert, ProcessedReading, SensorReading, utc_now_iso
from src.network import TCPClient, TCPServer
from src.pipeline import SignalProcessor
from src.sensor_simulator import SensorSimulator

logger = logging.getLogger(__name__)


class MonitorState(str, Enum):
    """Explicit lifecycle states for the MonitorController."""

    STOPPED = "STOPPED"
    STARTING = "STARTING"
    RUNNING = "RUNNING"
    STOPPING = "STOPPING"
    ERROR = "ERROR"


@dataclass(frozen=True)
class MonitorMetrics:
    """Snapshot of backend metrics and lifecycle state."""

    state: MonitorState
    mode: str
    last_error: str | None
    readings_received: int
    readings_processed: int
    readings_persisted: int
    alerts_detected: int
    alerts_persisted: int
    invalid_messages: int
    dropped_readings: int
    db_errors: int
    port: int | None


class MonitorController:
    """Manages the multithreaded TCP/SQLite monitoring pipeline safely."""

    def __init__(self, db_path: str | Path = "signal_monitor.db") -> None:
        self._db_path = str(db_path)
        self._lock = threading.Lock()
        self._state: MonitorState = MonitorState.STOPPED
        self._mode: str = "auto"
        self._last_error: str | None = None

        self._producer_stop_event: threading.Event | None = None
        self._server_stop_event: threading.Event | None = None
        self._processor_stop_event: threading.Event | None = None

        self._database: SignalDatabase | None = None
        self._server: TCPServer | None = None
        self._processor: SignalProcessor | None = None
        self._auto_client: TCPClient | None = None
        self._manual_client: TCPClient | None = None

        self._server_thread: threading.Thread | None = None
        self._processor_thread: threading.Thread | None = None
        self._sim_thread: threading.Thread | None = None

    @property
    def state(self) -> MonitorState:
        """Return the current lifecycle state."""
        with self._lock:
            return self._state

    def start(
        self,
        mode: str = "auto",
        host: str = "127.0.0.1",
        port: int = 0,
        sensor_id: str = "TEMP_01",
        manual_sensor_id: str = "MANUAL_01",
        interval: float = 0.5,
        window_size: int = 5,
        lower_threshold: float = 18.0,
        upper_threshold: float = 32.0,
        queue_size: int = 100,
    ) -> bool:
        """Start the monitoring pipeline idempotently.

        Returns:
            True if started, False if already running/starting/stopping.
        """
        if mode not in ("auto", "manual", "both"):
            raise ValueError(f"Unsupported mode: {mode!r}")

        with self._lock:
            if self._state in (MonitorState.RUNNING, MonitorState.STARTING, MonitorState.STOPPING):
                return False
            self._state = MonitorState.STARTING
            self._mode = mode
            self._last_error = None

        try:
            producer_stop = threading.Event()
            server_stop = threading.Event()
            processor_stop = threading.Event()

            reading_queue: queue.Queue[SensorReading] = queue.Queue(maxsize=queue_size)
            database = SignalDatabase(self._db_path)
            detector = AlertDetector(lower_threshold, upper_threshold)

            server = TCPServer(host, port, reading_queue, server_stop)
            server.start()

            processor = SignalProcessor(
                input_queue=reading_queue,
                database=database,
                alert_detector=detector,
                window_size=window_size,
                stop_event=processor_stop,
            )

            server_thread = threading.Thread(
                target=server.serve_forever,
                name="ControllerTCPServerThread",
                daemon=True,
            )
            processor_thread = threading.Thread(
                target=processor.run,
                name="ControllerProcessorThread",
                daemon=True,
            )
            server_thread.start()
            processor_thread.start()

            auto_client: TCPClient | None = None
            manual_client: TCPClient | None = None
            sim_thread: threading.Thread | None = None

            if mode in ("auto", "both"):
                auto_client = TCPClient(host, server.port)
                auto_client.connect()
                simulator = SensorSimulator(
                    sensor_id=sensor_id,
                    sampling_interval=interval,
                )
                sim_thread = threading.Thread(
                    target=simulator.stream_to_client,
                    args=(auto_client, producer_stop),
                    name="ControllerSimulatorThread",
                    daemon=True,
                )
                sim_thread.start()

            if mode in ("manual", "both"):
                manual_client = TCPClient(host, server.port)
                manual_client.connect()

            with self._lock:
                self._producer_stop_event = producer_stop
                self._server_stop_event = server_stop
                self._processor_stop_event = processor_stop
                self._database = database
                self._server = server
                self._processor = processor
                self._auto_client = auto_client
                self._manual_client = manual_client
                self._server_thread = server_thread
                self._processor_thread = processor_thread
                self._sim_thread = sim_thread
                self._state = MonitorState.RUNNING

            return True
        except Exception as exc:
            logger.exception("Failed to start MonitorController.")
            with self._lock:
                self._last_error = str(exc)
                self._state = MonitorState.ERROR
            return False

    def stop(self) -> bool:
        """Stop the monitoring pipeline idempotently without holding the lock during joins."""
        with self._lock:
            if self._state in (MonitorState.STOPPED, MonitorState.STOPPING):
                return False
            self._state = MonitorState.STOPPING

            producer_stop = self._producer_stop_event
            server_stop = self._server_stop_event
            processor_stop = self._processor_stop_event
            sim_thread = self._sim_thread
            manual_client = self._manual_client
            auto_client = self._auto_client
            server = self._server
            server_thread = self._server_thread
            processor_thread = self._processor_thread
            database = self._database

        # Ordered 3-stage shutdown outside the lock
        if producer_stop is not None:
            producer_stop.set()
        if sim_thread is not None:
            sim_thread.join(timeout=2.0)
            if sim_thread.is_alive():
                logger.warning("ControllerSimulatorThread did not stop within timeout.")

        if manual_client is not None:
            manual_client.close()
        if auto_client is not None:
            auto_client.close()

        if server_stop is not None:
            server_stop.set()
        if server is not None:
            server.close(timeout=2.0)
        if server_thread is not None:
            server_thread.join(timeout=2.0)
            if server_thread.is_alive():
                logger.warning("ControllerTCPServerThread did not stop within timeout.")

        if processor_stop is not None:
            processor_stop.set()
        if processor_thread is not None:
            processor_thread.join(timeout=5.0)
            if processor_thread.is_alive():
                logger.warning("ControllerProcessorThread did not finish draining within timeout.")

        if database is not None:
            database.close()

        with self._lock:
            self._database = None
            self._manual_client = None
            self._auto_client = None
            self._state = MonitorState.STOPPED
        return True

    def send_manual_reading(self, raw_text: str, sensor_id: str = "MANUAL_01") -> SensorReading:
        """Validate and transmit a manual reading over TCP."""
        value = parse_manual_temperature(raw_text)
        if value is None:
            raise ValueError("Enter a numeric temperature value.")

        reading = SensorReading(
            sensor_id=sensor_id,
            timestamp=utc_now_iso(),
            value=round(value, 4),
        )

        with self._lock:
            if self._state != MonitorState.RUNNING:
                raise RuntimeError("Monitor is not running. Start monitoring in 'manual' or 'both' mode.")
            if self._mode not in ("manual", "both") or self._manual_client is None:
                raise RuntimeError(f"Manual input is disabled in '{self._mode}' mode.")
            self._manual_client.send_reading(reading)

        return reading

    def get_metrics(self) -> MonitorMetrics:
        """Return a thread-safe snapshot of current backend metrics."""
        with self._lock:
            return MonitorMetrics(
                state=self._state,
                mode=self._mode,
                last_error=self._last_error,
                readings_received=self._server.received_count if self._server else 0,
                readings_processed=self._processor.processed_count if self._processor else 0,
                readings_persisted=self._processor.persisted_readings_count if self._processor else 0,
                alerts_detected=self._processor.alert_count if self._processor else 0,
                alerts_persisted=self._processor.persisted_alerts_count if self._processor else 0,
                invalid_messages=self._server.invalid_count if self._server else 0,
                dropped_readings=self._server.dropped_count if self._server else 0,
                db_errors=self._processor.db_error_count if self._processor else 0,
                port=self._server.port if self._server else None,
            )

    def fetch_recent_readings(
        self,
        limit: int = 200,
        sensor_id: str | None = None,
    ) -> list[ProcessedReading]:
        """Fetch recent readings from the active or on-disk SQLite database."""
        with self._lock:
            db = self._database
        if db is not None:
            return db.fetch_recent_readings(limit=limit, sensor_id=sensor_id)

        temp_db = SignalDatabase(self._db_path)
        try:
            return temp_db.fetch_recent_readings(limit=limit, sensor_id=sensor_id)
        finally:
            temp_db.close()

    def fetch_recent_alerts(
        self,
        limit: int = 50,
        sensor_id: str | None = None,
    ) -> list[Alert]:
        """Fetch recent alerts from the active or on-disk SQLite database."""
        with self._lock:
            db = self._database
        if db is not None:
            return temp_db_alerts(db, limit, sensor_id)

        temp_db = SignalDatabase(self._db_path)
        try:
            return temp_db.fetch_recent_alerts(limit=limit, sensor_id=sensor_id)
        finally:
            temp_db.close()


def temp_db_alerts(db: SignalDatabase, limit: int, sensor_id: str | None) -> list[Alert]:
    """Helper to fetch recent alerts from an open SignalDatabase."""
    return db.fetch_recent_alerts(limit=limit, sensor_id=sensor_id)
