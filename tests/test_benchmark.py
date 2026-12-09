import unittest

from session_migration.benchmark import run_memory_retention_case, run_suite
from session_migration.workload import WorkloadConfig, run_workload_case


class WorkloadBenchmarkTest(unittest.TestCase):
    def test_small_main_case_passes_all_gates(self) -> None:
        config = WorkloadConfig(
            name="unit-main",
            seed=1,
            initial_sessions=30,
            payload_bytes=24,
            workers=4,
            heartbeats_per_session=1,
            duplicate_threads=8,
            transport_latency_s=0.0,
            duplicate_deliveries=0,
            flaky_transport=False,
        )
        case = run_workload_case(config)

        failed = [name for name, passed in case["checks"].items() if not passed]
        self.assertEqual(failed, [])
        counters = case["metrics"]["counters"]
        self.assertEqual(counters["login_calls"], 13)
        self.assertEqual(counters["login_created"], 3)
        self.assertEqual(counters["login_replays"], 7)
        self.assertEqual(counters["login_key_reuses"], 3)
        self.assertEqual(counters["write_calls"], 30)
        self.assertEqual(case["verification"]["missing_count"], 0)
        self.assertEqual(case["rollback"]["source_session_count"], 33)
        self.assertEqual(case["rollback"]["target_session_count"], 33)
        self.assertLess(case["rollback"]["read_delay_s"], 5.0)

    def test_small_chaos_case_recovers_from_flaky_snapshot(self) -> None:
        config = WorkloadConfig(
            name="unit-chaos",
            seed=99,
            initial_sessions=12,
            payload_bytes=16,
            workers=3,
            heartbeats_per_session=1,
            duplicate_threads=6,
            transport_latency_s=0.0,
            duplicate_deliveries=1,
            flaky_transport=True,
        )
        case = run_workload_case(config)

        failed = [name for name, passed in case["checks"].items() if not passed]
        self.assertEqual(failed, [])
        self.assertEqual(case["metrics"]["counters"]["cutover_retries"], 1)
        self.assertEqual(case["migration"]["transport"]["snapshot_attempts"], 2)
        self.assertEqual(case["rollback"]["source_session_count"], 15)
        self.assertTrue(
            case["verification"]["post_cutover"][
                "source_target_fingerprint_match_after_rollback"
            ]
        )

    def test_memory_retention_boundaries(self) -> None:
        case = run_memory_retention_case(session_count=40, payload_bytes=32)

        failed = [name for name, passed in case["checks"].items() if not passed]
        self.assertEqual(failed, [])
        self.assertEqual(case["retention"]["before_deadline"]["removed_count"], 0)
        self.assertEqual(case["retention"]["before_deadline"]["remaining_sessions"], 40)
        self.assertEqual(case["retention"]["after_deadline"]["removed_count"], 40)
        self.assertEqual(case["retention"]["after_deadline"]["remaining_sessions"], 0)
        self.assertLessEqual(
            case["memory"]["rss_increment_bytes"],
            128 * 1024 * 1024,
        )

    def test_suite_reports_all_five_cases_passing(self) -> None:
        report = run_suite(memory_sessions=24)

        self.assertEqual(
            set(report["cases"]),
            {"main", "memory_retention", "chaos-seed-7", "chaos-seed-42", "chaos-seed-2026"},
        )
        failed = [name for name, passed in report["checks"].items() if not passed]
        self.assertEqual(failed, [])
        self.assertTrue(report["checks"]["suite_all_gates_passed"])


if __name__ == "__main__":
    unittest.main()
