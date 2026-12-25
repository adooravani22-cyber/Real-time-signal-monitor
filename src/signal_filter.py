"""Moving average signal filter with O(1) per-sample update."""

from __future__ import annotations

from collections import deque


class MovingAverageFilter:
    """Computes a streaming simple moving average over a fixed window.

    Mathematical formula:
        y[n] = (1 / k) * sum(x[n - i] for i in 0..k-1)
    where k = min(n + 1, window_size).

    Time complexity:
        O(1) per sample using a bounded deque and a running sum.
    Space complexity:
        O(window_size) to store the active window.
    """

    def __init__(self, window_size: int = 5) -> None:
        if isinstance(window_size, bool) or not isinstance(window_size, int) or window_size < 1:
            raise ValueError("window_size must be a positive integer.")
        self._window_size = window_size
        self._window: deque[float] = deque()
        self._running_sum: float = 0.0

    @property
    def window_size(self) -> int:
        """Return the configured maximum window size."""
        return self._window_size

    def update(self, value: float) -> float:
        """Add a new sample and return the updated moving average."""
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError("value must be a real number.")

        numeric_value = float(value)
        if len(self._window) == self._window_size:
            oldest = self._window.popleft()
            self._running_sum -= oldest

        self._window.append(numeric_value)
        self._running_sum += numeric_value
        return self._running_sum / len(self._window)

    def reset(self) -> None:
        """Clear the filter state."""
        self._window.clear()
        self._running_sum = 0.0
