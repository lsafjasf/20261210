import unittest

from arbitration.benchmark import LIMITS, generate_sample, run_benchmark


class BenchmarkGateTests(unittest.TestCase):
    def test_small_acceptance_run_passes_all_gates(self):
        report = run_benchmark(samples=2000, duplicate_replay_rounds=1)
        self.assertTrue(report["all_checks_passed"], report["checks"])
        self.assertEqual(report["counts"]["conflict_samples"], 2000)
        self.assertEqual(report["counts"]["determinism_rate"], 1.0)
        self.assertEqual(report["counts"]["applied_effects"], 2000)
        self.assertEqual(report["counts"]["unique_effect_identities"], 2000)
        self.assertEqual(report["counts"]["verification_errors"], 0)
        self.assertLessEqual(
            report["latency_ms"]["submit_to_confirm"]["p99_ms"], LIMITS["p99_ms"]
        )
        self.assertEqual(len(report["distribution"]["patterns"]), 10)
        self.assertIn("CAUSAL_DESCENDANT", report["distribution"]["reasons"])
        self.assertIn("IDENTICAL_PAYLOAD_CANONICAL", report["distribution"]["reasons"])

    def test_zero_duplicate_rounds_is_supported(self):
        report = run_benchmark(samples=200, duplicate_replay_rounds=0)
        self.assertEqual(report["counts"]["duplicate_submission_calls"], 0)
        self.assertTrue(report["checks"]["duplicate_retries_return_original"])
        self.assertTrue(report["all_checks_passed"], report["checks"])

    def test_sample_generation_is_deterministic(self):
        first = generate_sample(42, 1_765_000_000_000)
        second = generate_sample(42, 1_765_000_000_000)
        self.assertEqual(first, second)
        self.assertEqual(len(first["writes"]), 2)
        clusters = {w["cluster"] for w in first["writes"]}
        self.assertEqual(clusters, {"write-cluster-a", "write-cluster-b"})


if __name__ == "__main__":
    unittest.main()
