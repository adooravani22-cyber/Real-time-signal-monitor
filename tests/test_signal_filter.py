"""Unit tests for the MovingAverageFilter."""

import unittest

from src.signal_filter import MovingAverageFilter


class TestMovingAverageFilter(unittest.TestCase):
    def test_moving_average_window_3(self) -> None:
        filt = MovingAverageFilter(window_size=3)
        self.assertAlmostEqual(filt.update(10.0), 10.0)
        self.assertAlmostEqual(filt.update(20.0), 15.0)
        self.assertAlmostEqual(filt.update(30.0), 20.0)
        self.assertAlmostEqual(filt.update(40.0), 30.0)

    def test_invalid_window_size_raises(self) -> None:
        with self.assertRaises(ValueError):
            MovingAverageFilter(window_size=0)
        with self.assertRaises(ValueError):
            MovingAverageFilter(window_size=-2)

    def test_reset_clears_state(self) -> None:
        filt = MovingAverageFilter(window_size=2)
        filt.update(100.0)
        filt.reset()
        self.assertAlmostEqual(filt.update(10.0), 10.0)


if __name__ == "__main__":
    unittest.main()
