import unittest

from eco_mode.governor import Governor, Mode


class FakeClock:
    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class GovernorTest(unittest.TestCase):
    def setUp(self) -> None:
        self.clock = FakeClock()
        self.gov = Governor(
            idle_timeout=0.5,
            normal_interval=0.02,
            eco_interval=0.2,
            recovery_budget=0.1,
            clock=self.clock,
        )

    def test_enters_eco_after_idle_timeout(self) -> None:
        self.assertEqual(self.gov.mode, Mode.NORMAL)
        self.clock.advance(0.49)
        self.gov.poll(self.clock())
        self.assertIs(self.gov.mode, Mode.NORMAL)
        self.clock.advance(0.02)
        self.gov.poll(self.clock())
        self.assertIs(self.gov.mode, Mode.ECO)
        self.assertEqual(self.gov.current_interval, 0.2)

    def test_activity_instantly_restores_normal_mode(self) -> None:
        self.clock.advance(1.0)
        self.gov.poll(self.clock())
        self.assertIs(self.gov.mode, Mode.ECO)

        self.gov.record_activity()
        self.assertIs(self.gov.mode, Mode.NORMAL)
        self.assertTrue(self.gov.activity_event.is_set())

    def test_recovery_budget_is_100ms(self) -> None:
        self.clock.advance(1.0)
        self.gov.poll(self.clock())
        self.gov.record_activity()

        self.clock.advance(0.08)
        self.assertFalse(self.gov.is_recovered(self.clock()))
        elapsed = self.gov.mark_recovered(self.clock())
        self.assertLessEqual(elapsed, 0.1)
        self.assertTrue(self.gov.is_recovered(self.clock()))

    def test_eco_interval_never_below_normal(self) -> None:
        with self.assertRaises(ValueError):
            Governor(normal_interval=0.2, eco_interval=0.01)

    def test_snapshot_reports_mode_and_wakeups(self) -> None:
        self.gov.poll(self.clock())
        snap = self.gov.snapshot()
        self.assertEqual(snap["mode"], "normal")
        self.assertEqual(snap["wakeups"], 1)
        self.assertTrue(snap["recovered"])


if __name__ == "__main__":
    unittest.main()
