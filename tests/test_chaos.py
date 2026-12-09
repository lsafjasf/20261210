"""End-to-end seeded chaos and admission-profile tests."""

from __future__ import annotations

import json
import unittest

from signal_storm.chaos import (
    AdmissionConfig,
    ChaosConfig,
    run_admission_case,
    run_chaos_case,
)


class TestChaosScenarios(unittest.TestCase):
    def test_small_storm_seeds_preserve_every_task_once(self) -> None:
        for seed in (11, 22, 33):
            with self.subTest(seed=seed):
                config = ChaosConfig(
                    seed=seed,
                    task_count=96,
                    producer_threads=3,
                    signal_threads=2,
                    signals_per_thread=70,
                    workers=8,
                    max_outstanding=512,
                    task_interval_s=(0.0, 0.0),
                    signal_interval_s=(0.0, 0.0),
                    duplicate_signal_probability=0.25,
                    convergence_timeout_s=10.0,
                )
                result, _mode = run_chaos_case(config)

                self.assertTrue(
                    result.invariants_ok,
                    msg=(
                        f"missing={result.missing[:5]} duplicate={result.duplicated[:5]} "
                        f"failed={result.failed_tasks} "
                        f"signals={result.signals_sent}/"
                        f"{result.signals_applied}+{result.duplicate_signals}"
                    ),
                )
                self.assertEqual(len(result.expected_task_ids), 96)
                self.assertLessEqual(result.quiesce_s, 10.0)
                self.assertLessEqual(result.close_elapsed_s, 10.0)
                self.assertLessEqual(result.p99_end_to_end_ms, 300.0)
                self.assertLessEqual(result.p99_signal_ms, 300.0)
                self.assertLessEqual(result.rejection_ratio, 0.05)
                self.assertTrue(json.dumps(result.as_dict(), ensure_ascii=False))

    def test_admission_burst_stays_under_rejection_budget_and_recovers(self) -> None:
        result, _mode = run_admission_case(AdmissionConfig())
        self.assertTrue(
            result.gates_ok,
            msg=(
                f"edge={result.edge_rejection_ratio:.4%} "
                f"controller={result.controller_rejection_ratio:.4%} "
                f"p99={result.p99_end_to_end_ms:.1f}ms "
                f"missing={result.missing[:3]} duplicate={result.duplicated[:3]} "
                f"failed={result.failed_tasks}"
            ),
        )
        self.assertGreater(len(result.initial_rejected_ids), 0)
        self.assertEqual(len(result.missing), 0)
        self.assertEqual(len(result.duplicated), 0)


if __name__ == "__main__":
    unittest.main()
