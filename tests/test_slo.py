"""Hard-SLO tests backed by the threaded simulation scenarios."""

from __future__ import annotations

import unittest

from dbswitch.simulation import (
    run_duplicate_retries,
    run_loaded_cutover,
    run_target_unhealthy_rollback,
)


def _no_failed_checks(report) -> list[str]:
    return [line for line in report.checks if line.startswith("FAIL")]


class SloTest(unittest.TestCase):
    def test_loaded_cutover_meets_hard_slos(self) -> None:
        report = run_loaded_cutover()

        self.assertEqual(report.failed, 0)
        self.assertLess(report.failure_ratio, 0.001)
        self.assertLessEqual(report.switch_seconds, 5.0)
        self.assertLessEqual(report.max_queue_wait, 1.0)
        self.assertGreaterEqual(report.throughput_min_ratio, 0.80)
        self.assertEqual(report.dual_write_conflicts, 0)
        self.assertEqual(report.cross_store_attempts, 0)
        self.assertGreaterEqual(report.requests_migrated, 1)
        self.assertEqual(report.pending_leases, 0)
        self.assertTrue(
            all(line.startswith("PASS") for line in report.checks),
            msg="; ".join(_no_failed_checks(report)),
        )

    def test_health_failure_recovers_within_budget(self) -> None:
        report = run_target_unhealthy_rollback()

        self.assertTrue(report.recovered)
        self.assertEqual(report.failed, 0)
        self.assertLessEqual(report.switch_seconds, 5.0)
        self.assertEqual(report.dual_write_conflicts, 0)
        self.assertTrue(
            all(line.startswith("PASS") for line in report.checks),
            msg="; ".join(_no_failed_checks(report)),
        )

    def test_duplicate_retries_have_zero_conflicts(self) -> None:
        report = run_duplicate_retries()

        self.assertEqual(report.failed, 0)
        self.assertEqual(report.dual_write_conflicts, 0)
        self.assertGreaterEqual(report.cross_store_attempts, 1)
        self.assertTrue(
            all(line.startswith("PASS") for line in report.checks),
            msg="; ".join(_no_failed_checks(report)),
        )


if __name__ == "__main__":
    unittest.main()
