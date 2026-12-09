import unittest

from cache_migration import Origin, OriginBudget
from cache_migration.origin import OriginOverloaded


class OriginBudgetTest(unittest.TestCase):
    def setUp(self) -> None:
        # 基线 10 次/tick，窗口 5 tick -> 上限 100 次。
        self.budget = OriginBudget(
            baseline_per_tick=10.0, window_ticks=5, multiple=2.0
        )

    def test_enforces_two_times_baseline(self) -> None:
        for tick in range(3):
            self.budget.begin_tick()
            for _ in range(30):
                self.budget.acquire()
        self.budget.begin_tick()
        with self.assertRaises(OriginOverloaded):
            for _ in range(20):
                self.budget.acquire()
        self.assertGreaterEqual(self.budget.rejected, 1)

    def test_sliding_window_releases_capacity(self) -> None:
        self.budget.begin_tick()
        for _ in range(100):
            self.budget.acquire()
        with self.assertRaises(OriginOverloaded):
            self.budget.acquire()
        for _ in range(5):
            self.budget.begin_tick()
        self.budget.acquire()


class OriginTest(unittest.TestCase):
    def test_fetch_counts_calls(self) -> None:
        origin = Origin()
        origin.fetch("k1")
        origin.fetch("k2")
        self.assertEqual(origin.calls, 2)


if __name__ == "__main__":
    unittest.main()
