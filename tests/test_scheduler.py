import unittest

from eco_mode.governor import Governor, Mode
from eco_mode.scheduler import FixedRateTask, PatrolTask, Scheduler


class FakeClock:
    def __init__(self) -> None:
        self.now = 500.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class SchedulerTest(unittest.TestCase):
    def setUp(self) -> None:
        self.clock = FakeClock()
        self.gov = Governor(
            idle_timeout=0.5,
            normal_interval=0.02,
            eco_interval=0.2,
            clock=self.clock,
        )
        self.fixed_runs: list[float] = []
        self.patrol_runs: list[float] = []
        self.fixed = FixedRateTask(
            "timer", 0.1, lambda: self.fixed_runs.append(self.clock())
        )
        self.patrol = PatrolTask(
            "patrol", 0.1, lambda: self.patrol_runs.append(self.clock())
        )
        self.scheduler = Scheduler(self.gov, [self.fixed, self.patrol], clock=self.clock)

    def test_fixed_rate_task_never_drops_runs(self) -> None:
        self.scheduler.tick(self.clock())
        self.clock.advance(1.0)
        self.gov.poll(self.clock())
        self.assertIs(self.gov.mode, Mode.ECO)
        self.scheduler.tick(self.clock())

        self.assertGreater(self.fixed.catch_ups, 0)
        self.assertEqual(self.scheduler.missed_total(), 0)
        expected = int(1.0 // 0.1)
        self.assertEqual(self.fixed.runs, expected)

    def test_patrol_frequency_halves_in_eco(self) -> None:
        self.scheduler.tick(self.clock())
        self.assertEqual(self.patrol.effective_interval(Mode.NORMAL), 0.1)
        self.assertEqual(self.patrol.effective_interval(Mode.ECO), 0.2)

        self.clock.advance(0.1)
        self.scheduler.tick(self.clock())
        self.assertEqual(self.patrol.runs, 1)
        self.assertEqual(self.patrol.last_interval, 0.1)

        self.clock.advance(0.5)
        self.scheduler.tick(self.clock())
        self.assertIs(self.gov.mode, Mode.ECO)
        self.assertEqual(self.patrol.runs, 2)
        self.assertEqual(self.patrol.last_interval, 0.2)

    def test_activity_restores_normal_patrol_interval(self) -> None:
        self.scheduler.tick(self.clock())
        self.clock.advance(1.0)
        self.scheduler.tick(self.clock())
        self.assertIs(self.gov.mode, Mode.ECO)

        self.gov.record_activity()
        self.clock.advance(0.25)
        self.scheduler.tick(self.clock())
        self.assertIs(self.gov.mode, Mode.NORMAL)
        self.assertEqual(self.patrol.last_interval, 0.1)

    def test_zero_misses_across_long_eco_window(self) -> None:
        self.scheduler.tick(self.clock())
        for _ in range(20):
            self.clock.advance(0.2)
            self.scheduler.tick(self.clock())
        expected = int(4.0 // self.fixed.interval)
        self.assertEqual(self.fixed.runs, expected)
        self.assertEqual(self.scheduler.missed_total(), 0)
        self.assertGreater(self.fixed.catch_ups, 0)


if __name__ == "__main__":
    unittest.main()
