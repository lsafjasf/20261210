import unittest

from router_migration import RolloutDecision, RolloutPolicy, RolloutStage, SlaReport
from router_migration.policy import select_generation


def report(**overrides):
    base = dict(
        total=1000,
        errors=0,
        misroutes=0,
        duplicates=0,
        queued=0,
        convergence_ms=None,
        normal_p99_ms=50.0,
        queued_p99_ms=None,
        p99_limit_ms=200.0,
        convergence_limit_s=5.0,
    )
    base.update(overrides)
    return SlaReport(**base)


class SelectionTest(unittest.TestCase):
    def test_deterministic_and_monotonic(self):
        key = "tenant-7"
        choices = {percent: select_generation(key, percent) for percent in range(0, 101)}
        self.assertEqual(choices[0], 0)
        self.assertEqual(choices[100], 1)
        for lower, higher in zip(range(100), range(1, 101)):
            self.assertLessEqual(choices[lower], choices[higher])

    def test_distribution_tracks_percent(self):
        keys = [f"key-{index}" for index in range(5000)]
        for percent in (1, 10, 50, 90):
            share = sum(select_generation(key, percent) for key in keys) / len(keys)
            self.assertAlmostEqual(share, percent / 100.0, delta=0.03)


class RolloutPolicyTest(unittest.TestCase):
    def setUp(self):
        self.policy = RolloutPolicy(
            plan=(
                RolloutStage(1, 100, 0.0),
                RolloutStage(10, 200, 0.0),
                RolloutStage(100, 300, 0.0),
            )
        )

    def test_hold_until_enough_samples(self):
        stage = self.policy.stage_at(1)
        self.assertEqual(
            self.policy.evaluate(stage, report(total=50), elapsed_s=1.0),
            RolloutDecision.HOLD,
        )

    def test_advance_after_stage_criteria_met(self):
        stage = self.policy.stage_at(1)
        self.assertEqual(
            self.policy.evaluate(stage, report(total=100), elapsed_s=0.0),
            RolloutDecision.ADVANCE,
        )

    def test_complete_at_full_ramp(self):
        stage = self.policy.stage_at(100)
        self.assertEqual(
            self.policy.evaluate(stage, report(total=300), elapsed_s=0.0),
            RolloutDecision.COMPLETE,
        )

    def test_rollback_on_misroute_duplicate_and_p99_breach(self):
        stage = self.policy.stage_at(10)
        self.assertEqual(
            self.policy.evaluate(stage, report(misroutes=1), elapsed_s=9.0),
            RolloutDecision.ROLLBACK,
        )
        self.assertEqual(
            self.policy.evaluate(stage, report(duplicates=1), elapsed_s=9.0),
            RolloutDecision.ROLLBACK,
        )
        self.assertEqual(
            self.policy.evaluate(stage, report(normal_p99_ms=201.0), elapsed_s=9.0),
            RolloutDecision.ROLLBACK,
        )

    def test_rollback_steps_descend_to_zero(self):
        self.assertEqual(self.policy.rollback_steps(100), (10, 1, 0))
        self.assertEqual(self.policy.rollback_steps(10), (1, 0))

    def test_invalid_plan_rejected(self):
        with self.assertRaises(ValueError):
            RolloutPolicy(plan=(RolloutStage(50, 1, 0.0), RolloutStage(10, 1, 0.0)))
        with self.assertRaises(ValueError):
            RolloutPolicy(plan=(RolloutStage(50, 1, 0.0),))


if __name__ == "__main__":
    unittest.main()
