"""Unit tests for the budget controller and low-priority queue."""

import unittest

from cpu_budget.controller import BudgetController, Observation
from cpu_budget.scheduler import LowPriorityQueue, LowPriorityTask
from cpu_budget.slo import SloConfig


def make_obs(**overrides):
    base = dict(
        fg_demand=0.4,
        fg_throughput_ratio=1.0,
        fg_p99_ms=80.0,
        bg_done_this_hour=30.0,
        bg_baseline_hourly=36.0,
        hour_elapsed_s=1800.0,
        bg_rate_per_share=0.02,
        bg_backlogged=True,
    )
    base.update(overrides)
    return Observation(**base)


class TestSloConfig(unittest.TestCase):
    def test_rejects_invalid_cap(self):
        with self.assertRaises(ValueError):
            SloConfig(total_cpu_cap=1.5)

    def test_defaults_match_business_slos(self):
        slo = SloConfig()
        self.assertEqual(slo.total_cpu_cap, 0.85)
        self.assertEqual(slo.fg_throughput_floor, 0.90)
        self.assertEqual(slo.fg_p99_limit_ms, 200.0)
        self.assertEqual(slo.bg_hourly_progress_floor, 0.60)


class TestBudgetController(unittest.TestCase):
    def setUp(self):
        self.controller = BudgetController()

    def test_total_never_exceeds_cap(self):
        for demand in (0.1, 0.5, 0.9, 1.2):
            alloc = self.controller.step(make_obs(fg_demand=demand))
            self.assertLessEqual(alloc.total, 0.85 + 1e-9)

    def test_foreground_gets_demand_when_healthy(self):
        alloc = self.controller.step(make_obs(fg_demand=0.4))
        self.assertGreaterEqual(alloc.fg_share, 0.4)

    def test_foreground_boosted_under_pressure(self):
        obs = make_obs(fg_demand=0.6, fg_throughput_ratio=0.7, fg_p99_ms=300.0)
        first = self.controller.step(obs)
        second = self.controller.step(obs)
        self.assertGreaterEqual(second.fg_share, 0.6)

    def test_background_floor_covers_hourly_debt(self):
        obs = make_obs(bg_done_this_hour=0.0, hour_elapsed_s=3500.0)
        alloc = self.controller.step(obs)
        self.assertGreater(alloc.bg_share, 0.0)

    def test_foreground_preempts_background_under_contention(self):
        obs = make_obs(
            fg_demand=0.8,
            fg_throughput_ratio=0.85,
            fg_p99_ms=250.0,
            bg_done_this_hour=0.0,
            hour_elapsed_s=3000.0,
        )
        alloc = self.controller.step(obs)
        self.assertGreaterEqual(alloc.fg_share, 0.8)
        self.assertLessEqual(alloc.total, 0.85 + 1e-9)

    def test_idle_background_frees_budget_for_low_priority(self):
        obs = make_obs(
            fg_demand=0.3,
            bg_done_this_hour=40.0,
            bg_baseline_hourly=36.0,
            bg_backlogged=False,
        )
        alloc = self.controller.step(obs)
        self.assertGreater(alloc.lp_share, 0.0)


class TestLowPriorityQueue(unittest.TestCase):
    def test_tasks_queue_without_budget(self):
        queue = LowPriorityQueue()
        queue.submit(LowPriorityTask("a", cpu_cost=1.0))
        self.assertEqual(queue.admit(0.0, 1.0), [])
        self.assertEqual(queue.depth, 1)

    def test_fifo_admission_with_credit(self):
        queue = LowPriorityQueue()
        queue.submit(LowPriorityTask("a", cpu_cost=0.5))
        queue.submit(LowPriorityTask("b", cpu_cost=0.5))
        admitted = queue.admit(0.6, 1.0)
        self.assertEqual([t.task_id for t in admitted], ["a"])
        admitted = queue.admit(0.6, 1.0)
        self.assertEqual([t.task_id for t in admitted], ["b"])


if __name__ == "__main__":
    unittest.main()
