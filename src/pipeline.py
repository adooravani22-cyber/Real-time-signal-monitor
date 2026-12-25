"""Producer-consumer processing pipeline using threading and a bounded queue."""

from __future__ import annotations

import logging
import queue
import threading

from src.alert_detector import AlertDetector
from src.database import DatabaseError, SignalDatabase
from src.models import ProcessedReading, SensorReading
from src.signal_filter import MovingAverageFilter

logger = logging.getLogger(__name__)


class SignalProcessor:
    """Consumes raw SensorReadings from a queue, filters them, detects alerts, and stores results."""

    def __init__(
        self,
        input_queue: queue.Queue[SensorReading],
        database: SignalDatabase,
        alert_detector: AlertDetector,
        window_size: int = 5,
        stop_event: threading.Event | None = None,
    ) -> None:
        self._input_queue = input_queue
        self._database = database
        self._alert_detector = alert_detector
        self._window_size = window_size
        self._stop_event = stop_event or threading.Event()
        self._filters: dict[str, MovingAverageFilter] = {}
        self.processed_count: int = 0
        self.persisted_readings_count: int = 0
        self.alert_count: int = 0
        self.persisted_alerts_count: int = 0
        self.db_error_count: int = 0

    def _get_filter(self, sensor_id: str) -> MovingAverageFilter:
        """Return the MovingAverageFilter for a given sensor_id."""
        if sensor_id not in self._filters:
            self._filters[sensor_id] = MovingAverageFilter(window_size=self._window_size)
        return self._filters[sensor_id]

    def process_one(self, reading: SensorReading) -> ProcessedReading:
        """Filter a single reading, check for alerts, and persist to SQLite."""
        sensor_filter = self._get_filter(reading.sensor_id)
        filtered_value = sensor_filter.update(reading.value)

        processed = ProcessedReading(
            sensor_id=reading.sensor_id,
            timestamp=reading.timestamp,
            raw_value=reading.value,
            filtered_value=round(filtered_value, 4),
        )

        try:
            self._database.insert_reading(processed)
            self.persisted_readings_count += 1
        except DatabaseError as exc:
            self.db_error_count += 1
            logger.error("Database error storing reading: %s", exc)

        alert = self._alert_detector.check(reading)
        if alert is not None:
            self.alert_count += 1
            logger.warning(
                "ALERT [%s] sensor=%s value=%.2f threshold=%.2f",
                alert.alert_type,
                alert.sensor_id,
                alert.value,
                alert.threshold,
            )
            try:
                self._database.insert_alert(alert)
                self.persisted_alerts_count += 1
            except DatabaseError as exc:
                self.db_error_count += 1
                logger.error("Database error storing alert: %s", exc)

        self.processed_count += 1
        return processed

    def run(self) -> None:
        """Consume readings until stop_event is set and the queue is drained."""
        while not self._stop_event.is_set() or not self._input_queue.empty():
            try:
                reading = self._input_queue.get(timeout=0.2)
            except queue.Empty:
                continue

            try:
                self.process_one(reading)
            finally:
                self._input_queue.task_done()
