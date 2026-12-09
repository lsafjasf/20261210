"""End-to-end SLO tests: run the mixed-load scenario and check every SLO."""

import unittest

from simulation.engine import Simulation
from simulation.run_demo import arrival_profile, evaluate


class TestMixedLoadSlos(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sim = Simulation()
        cls.records = cls.sim.run(duration_s=7200.0, arrival_profile=arrival_profile)
        cls.report = evaluate(cls.records, cls.sim)

    def test_foreground_throughput_above_floor(self):
        self.assertGreaterEqual(self.report["fg_throughput_ratio"], 0.90)

    def test_foreground_p99_within_limit(self):
        self.assertLessEqual(self.report["fg_p99_worst_ms"], 200.0)

    def test_background_hourly_floor(self):
        for ratio in self.report["bg_hourly_ratios"]:
            self.assertGreaterEqual(ratio, 0.60)

    def test_total_cpu_capped(self):
        self.assertLessEqual(self.report["max_total_cpu"], 0.85 + 1e-9)

    def test_all_slos_met(self):
        self.assertTrue(self.report["ok"])


if __name__ == "__main__":
    unittest.main()
