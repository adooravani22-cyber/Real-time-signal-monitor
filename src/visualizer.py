"""Matplotlib visualization with graceful fallback for headless environments."""

from __future__ import annotations

import logging
from pathlib import Path

from src.models import Alert, ProcessedReading

logger = logging.getLogger(__name__)


def plot_signals(
    readings: list[ProcessedReading],
    alerts: list[Alert],
    lower_threshold: float,
    upper_threshold: float,
    output_path: str | Path = "signal_plot.png",
    show_gui: bool = True,
) -> bool:
    """Plot raw vs. filtered signals and highlight threshold alerts.

    Returns:
        True if a plot was generated (saved or displayed), False otherwise.
    """
    if not readings:
        logger.warning("No readings available to plot.")
        return False

    try:
        import matplotlib
        if not show_gui:
            matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except Exception as exc:
        logger.warning("Matplotlib unavailable (%s). Skipping plot.", exc)
        return False

    indices = list(range(len(readings)))
    raw_values = [r.raw_value for r in readings]
    filtered_values = [r.filtered_value for r in readings]

    alert_timestamps = {a.timestamp for a in alerts}
    alert_indices = [i for i, r in enumerate(readings) if r.timestamp in alert_timestamps]
    alert_values = [readings[i].raw_value for i in alert_indices]

    fig, ax = plt.subplots(figsize=(10, 5))
    ax.plot(indices, raw_values, label="Raw Signal", color="#64748b", alpha=0.6, linewidth=1.2)
    ax.plot(indices, filtered_values, label="Filtered Signal (Moving Avg)", color="#2563eb", linewidth=2.0)
    ax.axhline(upper_threshold, color="#dc2626", linestyle="--", linewidth=1.0, label=f"Upper Threshold ({upper_threshold})")
    ax.axhline(lower_threshold, color="#ea580c", linestyle="--", linewidth=1.0, label=f"Lower Threshold ({lower_threshold})")

    if alert_indices:
        ax.scatter(alert_indices, alert_values, color="#dc2626", zorder=5, label="Abnormal Reading (Alert)")

    ax.set_title("Real-Time Signal Monitor")
    ax.set_xlabel("Sample Index")
    ax.set_ylabel("Sensor Value")
    ax.legend(loc="best")
    ax.grid(True, linestyle=":", alpha=0.5)
    fig.tight_layout()

    saved_path = Path(output_path)
    fig.savefig(saved_path, dpi=150)
    logger.info("Saved signal plot to %s", saved_path)

    if show_gui:
        try:
            plt.show()
        except Exception as exc:
            logger.warning("Graphical display unavailable (%s). Plot saved to %s.", exc, saved_path)
    plt.close(fig)
    return True
