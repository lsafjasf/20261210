"""Fast contract tests over the same campaign/oracle machinery as the SLO
benchmark.  The strict 85% throughput and 256 MiB gates are owned by
``benchmarks.slo_benchmark`` (best-of timing at acceptance scale); these
tests pin the correctness/quality contracts deterministically."""

import unittest

from benchmarks.slo_benchmark import (
    MEMORY_LIMIT_BYTES,
    healthy_exhaustive_check,
    measure_memory,
    measure_throughput,
    run_fault_campaign,
)


class FaultCampaignContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.campaign = run_fault_campaign(trials=36, n=140, oracle_trials=80)

    def test_zero_out_of_bounds_accesses(self):
        self.assertEqual(self.campaign.oob_accesses, 0)

    def test_legal_read_rate_is_100_percent(self):
        self.assertGreater(self.campaign.legal_total, 0)
        self.assertEqual(self.campaign.legal_ok, self.campaign.legal_total)
        self.assertEqual(self.campaign.legal_read_rate, 1.0)

    def test_localization_accuracy_is_100_percent(self):
        self.assertEqual(self.campaign.exact_matches, self.campaign.trials)
        self.assertEqual(self.campaign.localization_accuracy, 1.0)

    def test_independent_oracle_agrees(self):
        self.assertEqual(self.campaign.oracle_agreements, self.campaign.oracle_trials)
        self.assertEqual(self.campaign.oracle_accuracy, 1.0)

    def test_no_campaign_diagnostics(self):
        self.assertEqual(
            self.campaign.mismatches,
            [],
            msg="\n".join(self.campaign.mismatches[:10]),
        )

    def test_all_three_fault_families_covered(self):
        counts = self.campaign.scenario_counts
        self.assertIn("reverse", counts)
        self.assertIn("truncate", counts)
        self.assertIn("overflow", counts)
        self.assertEqual(sum(counts.values()), self.campaign.trials)


class HealthyAndPerformanceContractTests(unittest.TestCase):
    def test_healthy_corpus_exhaustive_read_rate(self):
        ok, total = healthy_exhaustive_check(count=300)
        self.assertEqual((ok, total), (300, 300))

    def test_throughput_streams_are_equivalent(self):
        result = measure_throughput(count=4_000, reads=60_000, trials=2)
        self.assertTrue(result.checksum_match)
        # Loose smoke floor only; the enforced SLO gate is >= 0.85 in the
        # full best-of benchmark to avoid contention-sensitive unit flakes.
        self.assertGreater(result.ratio, 0.5)

    def test_memory_stays_under_256_mib(self):
        result = measure_memory(count=5_000, read_pass=5_000)
        self.assertLessEqual(result.conservative_peak, MEMORY_LIMIT_BYTES)


if __name__ == "__main__":
    unittest.main()
