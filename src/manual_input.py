"""Interactive manual temperature input over TCP."""

from __future__ import annotations

import logging
import math
import threading
from typing import Callable

from src.models import SensorReading, ValidationError, utc_now_iso
from src.network import TCPClient

logger = logging.getLogger(__name__)


def parse_manual_temperature(raw_text: str) -> float | None:
    """Parse user input into a finite float, or None if the user wants to quit.

    Args:
        raw_text: Raw string entered by the user.

    Returns:
        A finite float value, or None if the user entered 'q' (case-insensitive).

    Raises:
        ValueError: If the input is empty, non-numeric, NaN, or infinity.
    """
    cleaned = raw_text.strip()
    if not cleaned:
        raise ValueError("Input cannot be empty. Enter a number or 'q' to quit.")

    if cleaned.lower() == "q":
        return None

    try:
        value = float(cleaned)
    except ValueError as exc:
        raise ValueError(f"Invalid numeric input: {cleaned!r}. Enter a number or 'q' to quit.") from exc

    if not math.isfinite(value):
        raise ValueError("Temperature must be a finite number (NaN and infinity are not allowed).")

    return value


def run_manual_input(
    client: TCPClient,
    stop_event: threading.Event,
    sensor_id: str = "MANUAL_01",
    input_func: Callable[[str], str] = input,
    output_func: Callable[[str], None] = print,
) -> int:
    """Prompt the user for temperature readings and send them over TCP.

    Returns:
        The number of valid readings sent.
    """
    sent_count = 0
    output_func(f"Manual input started for sensor '{sensor_id}'. Enter a temperature or 'q' to quit.")

    while not stop_event.is_set():
        try:
            raw_text = input_func("Enter temperature (or 'q' to quit): ")
        except (EOFError, KeyboardInterrupt):
            output_func("\nExiting manual input.")
            break

        try:
            value = parse_manual_temperature(raw_text)
        except ValueError as exc:
            output_func(f"Invalid input: {exc}")
            continue

        if value is None:
            output_func("Exiting manual input.")
            break

        try:
            reading = SensorReading(
                sensor_id=sensor_id,
                timestamp=utc_now_iso(),
                value=round(value, 4),
            )
            client.send_reading(reading)
            sent_count += 1
            output_func(f"Sent {reading.value} for {reading.sensor_id} for processing.")
        except (ValidationError, OSError) as exc:
            logger.error("Failed to send manual reading: %s", exc)
            output_func(f"Error sending reading: {exc}")
            break

    return sent_count
