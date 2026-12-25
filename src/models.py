"""Data models and validation for the Real-Time Signal Monitor."""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any


class ValidationError(ValueError):
    """Raised when a sensor reading or message fails validation."""


@dataclass(frozen=True)
class SensorReading:
    """Represents a single validated sensor reading.

    Attributes:
        sensor_id: Unique identifier for the sensor (e.g., "TEMP_01").
        timestamp: ISO-8601 UTC timestamp string.
        value: Numeric measurement value.
    """

    sensor_id: str
    timestamp: str
    value: float

    def __post_init__(self) -> None:
        if not isinstance(self.sensor_id, str) or not self.sensor_id.strip():
            raise ValidationError("sensor_id must be a non-empty string.")
        if not isinstance(self.timestamp, str) or not self.timestamp.strip():
            raise ValidationError("timestamp must be a non-empty ISO-8601 string.")
        try:
            datetime.fromisoformat(self.timestamp.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValidationError(f"Invalid ISO-8601 timestamp: {self.timestamp!r}") from exc
        if isinstance(self.value, bool) or not isinstance(self.value, (int, float)):
            raise ValidationError("value must be a real number.")
        if not math.isfinite(self.value):
            raise ValidationError("value must be a finite number (not NaN or infinity).")

    def to_json_line(self) -> str:
        """Serialize the reading to a newline-delimited JSON string."""
        payload = {
            "sensor_id": self.sensor_id,
            "timestamp": self.timestamp,
            "value": float(self.value),
        }
        return json.dumps(payload) + "\n"

    @classmethod
    def from_json_line(cls, line: str) -> SensorReading:
        """Parse and validate a single JSON line into a SensorReading.

        Args:
            line: A JSON-encoded string representing one sensor reading.

        Returns:
            A validated SensorReading instance.

        Raises:
            ValidationError: If the JSON is malformed or fields are invalid.
        """
        if not isinstance(line, str) or not line.strip():
            raise ValidationError("Message line must be a non-empty string.")

        try:
            data: Any = json.loads(line)
        except json.JSONDecodeError as exc:
            raise ValidationError(f"Malformed JSON: {exc}") from exc

        if not isinstance(data, dict):
            raise ValidationError("JSON message must be an object.")

        missing = {"sensor_id", "timestamp", "value"} - data.keys()
        if missing:
            raise ValidationError(f"Missing required fields: {sorted(missing)}")

        return cls(
            sensor_id=data["sensor_id"],
            timestamp=data["timestamp"],
            value=float(data["value"]) if isinstance(data["value"], (int, float)) and not isinstance(data["value"], bool) else data["value"],
        )


@dataclass(frozen=True)
class ProcessedReading:
    """Represents a sensor reading after moving-average filtering."""

    sensor_id: str
    timestamp: str
    raw_value: float
    filtered_value: float


@dataclass(frozen=True)
class Alert:
    """Represents a threshold violation detected on a sensor reading."""

    sensor_id: str
    timestamp: str
    alert_type: str
    value: float
    threshold: float


def utc_now_iso() -> str:
    """Return the current UTC time as an ISO-8601 string."""
    return datetime.now(timezone.utc).isoformat()
