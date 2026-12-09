import unittest

from eco_mode.metrics import LatencyTracker


class LatencyTrackerTest(unittest.TestCase):
    def test_percentile_nearest_rank(self) -> None:
        tracker = LatencyTracker()
        for value in range(1, 101):
            tracker.record(float(value))
        self.assertEqual(tracker.count, 100)
        self.assertEqual(tracker.percentile(50), 51.0)
        self.assertEqual(tracker.p99, 99.0)

    def test_empty_tracker_returns_zero(self) -> None:
        tracker = LatencyTracker()
        self.assertEqual(tracker.p99, 0.0)
        self.assertEqual(tracker.count, 0)

    def test_negative_values_clamped(self) -> None:
        tracker = LatencyTracker()
        tracker.record(-1.0)
        self.assertEqual(tracker.p99, 0.0)

    def test_invalid_percentile_rejected(self) -> None:
        tracker = LatencyTracker()
        tracker.record(0.01)
        with self.assertRaises(ValueError):
            tracker.percentile(101)


if __name__ == "__main__":
    unittest.main()
