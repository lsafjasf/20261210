import unittest
from pathlib import Path

from batchwal.crashlab import run_crash_matrix, run_subprocess_kill_case
from tests.helpers import temporary_directory


class CrashLabTests(unittest.TestCase):
    def test_deterministic_fault_matrix_has_no_loss_or_duplicate_lsn(self) -> None:
        report = run_crash_matrix(
            range(1, 9),
            rounds=2,
            producers=4,
            commits_per_producer=5,
            batch_size=2,
            segment_max_bytes=384,
        )
        self.assertTrue(report["passed"], report["failures"])
        self.assertEqual(8, report["passed_seeds"])
        self.assertGreater(report["total_acknowledged_records"], 0)
        self.assertLessEqual(report["max_recovery_seconds"], 10.0)

    def test_real_subprocess_kill_recovers_acked_boundaries(self) -> None:
        with temporary_directory() as tmp:
            case = run_subprocess_kill_case(
                Path(tmp) / "kill-matrix",
                case_id=1,
                duration_seconds=0.22,
                producers=6,
                batch_size=2,
            )
            self.assertTrue(case["passed"], {
                "checks": case["checks"],
                "missing": case["missing_lsns"],
                "mismatched": case["mismatched_lsns"],
                "error": case["reopen_error"],
                "log": Path(case["worker_log"]).read_text(errors="replace")[-2000:],
            })

    def test_group_commit_under_fault_power_cuts(self) -> None:
        report = run_crash_matrix(
            range(1, 5),
            rounds=1,
            producers=4,
            commits_per_producer=4,
            batch_size=2,
            segment_max_bytes=384,
            use_group_commit=True,
            group_flush_interval_ms=1.0,
        )
        self.assertTrue(report["passed"], report["failures"])
        self.assertEqual(4, report["passed_seeds"])


if __name__ == "__main__":
    unittest.main()
