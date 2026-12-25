"""Realistic sensor reading simulator with configurable noise and anomalies."""

from __future__ import annotations

import logging
import random
import threading

from src.models import SensorReading, utc_now_iso
from src.network import TCPClient

logger = logging.getLogger(__name__)


class SensorSimulator:
    """Simulates a physical sensor producing noisy normal and occasional abnormal readings."""

    def __init__(
        self,
        sensor_id: str = "TEMP_01",
        base_value: float = 25.0,
        noise_std: float = 1.0,
        sampling_interval: float = 0.2,
        anomaly_probability: float = 0.1,
        anomaly_magnitude: float = 15.0,
        seed: int | None = None,
    ) -> None:
        if sampling_interval <= 0:
            raise ValueError("sampling_interval must be positive.")
        if noise_std < 0:
            raise ValueError("noise_std cannot be negative.")
        if not 0.0 <= anomaly_probability <= 1.0:
            raise ValueError("anomaly_probability must be between 0.0 and 1.0.")

        self.sensor_id = sensor_id
        self.base_value = base_value
        self.noise_std = noise_std
        self.sampling_interval = sampling_interval
        self.anomaly_probability = anomaly_probability
        self.anomaly_magnitude = anomaly_magnitude
        self._rng = random.Random(seed)

    def generate_reading(self) -> SensorReading:
        """Generate a single simulated SensorReading."""
        value = self.base_value + self._rng.gauss(0.0, self.noise_std)
        if self._rng.random() < self.anomaly_probability:
            direction = self._rng.choice([-1.0, 1.0])
            value += direction * self.anomaly_magnitude

        return SensorReading(
            sensor_id=self.sensor_id,
            timestamp=utc_now_iso(),
            value=round(value, 4),
        )

    def stream_to_client(
        self,
        client: TCPClient,
        stop_event: threading.Event,
        max_readings: int | None = None,
    ) -> int:
        """Continuously generate and send readings until stopped or max_readings reached."""
        sent_count = 0
        while not stop_event.is_set():
            if max_readings is not None and sent_count >= max_readings:
                break

            reading = self.generate_reading()
            try:
                client.send_reading(reading)
                sent_count += 1
            except OSError as exc:
                logger.error("Failed to send reading: %s", exc)
                break

            stop_event.wait(self.sampling_interval)

        return sent_count
