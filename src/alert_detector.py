"""Threshold-based alert detection for sensor readings."""

from __future__ import annotations

from src.models import Alert, SensorReading


class AlertDetector:
    """Detects upper and lower threshold violations on sensor readings."""

    def __init__(self, lower_threshold: float, upper_threshold: float) -> None:
        if lower_threshold >= upper_threshold:
            raise ValueError("lower_threshold must be strictly less than upper_threshold.")
        self._lower_threshold = float(lower_threshold)
        self._upper_threshold = float(upper_threshold)

    @property
    def lower_threshold(self) -> float:
        """Return the configured lower threshold."""
        return self._lower_threshold

    @property
    def upper_threshold(self) -> float:
        """Return the configured upper threshold."""
        return self._upper_threshold

    def check(self, reading: SensorReading) -> Alert | None:
        """Evaluate a reading against configured thresholds.

        Args:
            reading: A validated SensorReading.

        Returns:
            An Alert if a threshold is violated, otherwise None.
        """
        if reading.value > self._upper_threshold:
            return Alert(
                sensor_id=reading.sensor_id,
                timestamp=reading.timestamp,
                alert_type="HIGH_THRESHOLD",
                value=reading.value,
                threshold=self._upper_threshold,
            )
        if reading.value < self._lower_threshold:
            return Alert(
                sensor_id=reading.sensor_id,
                timestamp=reading.timestamp,
                alert_type="LOW_THRESHOLD",
                value=reading.value,
                threshold=self._lower_threshold,
            )
        return None
