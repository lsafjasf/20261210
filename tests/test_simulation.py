import unittest

from cache_migration import (
    MigrationConfig,
    Simulation,
    SimulationConfig,
)
from cache_migration.migration import MigrationPhase


def fast_config(**overrides) -> SimulationConfig:
    config = SimulationConfig(
        key_space_size=1500,
        requests_per_tick=800,
        baseline_ticks=10,
        baseline_capacity=500,
    )
    config.migration = MigrationConfig(
        warmup_ticks=20,
        extension_ticks=5,
        gate_window_ticks=5,
        ramp_step=0.1,
    )
    for key, value in overrides.items():
        setattr(config, key, value)
    return config


class EndToEndMigrationTest(unittest.TestCase):
    def test_warmup_then_cutover_meets_all_slos(self) -> None:
        sim = Simulation(fast_config())
        sim.run()

        self.assertIs(sim.controller.phase, MigrationPhase.CUT_OVER)
        gate = sim.controller.last_gate
        self.assertIsNotNone(gate)
        self.assertEqual(gate.error_rate, 0.0)
        self.assertGreaterEqual(gate.hit_rate, 0.70)
        self.assertLessEqual(gate.p99_ms, 150.0)
        self.assertLessEqual(gate.origin_multiple, 2.0)

        post_cutover = [
            report for report in sim.reports
            if report.phase == MigrationPhase.CUT_OVER.value
        ]
        self.assertTrue(post_cutover)
        for report in post_cutover:
            self.assertEqual(report.error_rate, 0.0)
            self.assertGreaterEqual(report.hit_rate, 0.70)
            self.assertLessEqual(report.p99_ms, 150.0)

        total_origin = sum(report.origin_calls for report in sim.reports)
        ticks = len(sim.reports)
        self.assertLessEqual(
            total_origin / ticks,
            sim.baseline_origin_per_tick * 2.0,
        )
        self.assertEqual(sim.new_cluster.capacity, sim.config.baseline_capacity)

    def test_ramp_progresses_toward_full_traffic(self) -> None:
        sim = Simulation(fast_config())
        sim.run()
        fractions = [report.warm_fraction for report in sim.reports]
        self.assertLess(fractions[0], 0.5)
        self.assertEqual(fractions[-1], 1.0)


class ColdCutoverTest(unittest.TestCase):
    def test_cold_new_cluster_is_blocked_and_rolls_back(self) -> None:
        config = fast_config()
        config.migration = MigrationConfig(
            warmup_ticks=1,
            extension_ticks=0,
            gate_window_ticks=1,
            ramp_step=1.0,
        )
        sim = Simulation(config)
        sim.run_baseline()
        # 新集群容量远小于工作集，短预热无法建立有效工作集。
        sim.new_cluster.resize(config.shard_count)
        sim.run_migration()

        self.assertIs(sim.controller.phase, MigrationPhase.ROLLED_BACK)
        self.assertFalse(sim.router.cut_over)
        gate = sim.controller.last_gate
        self.assertFalse(gate.passed)


class ExtensionTest(unittest.TestCase):
    def extension_config(self) -> SimulationConfig:
        config = SimulationConfig(
            key_space_size=3000,
            requests_per_tick=1000,
            baseline_ticks=8,
            baseline_capacity=260,
        )
        config.migration = MigrationConfig(
            warmup_ticks=2,
            extension_ticks=6,
            gate_window_ticks=2,
            ramp_step=1.0,
        )
        return config

    def test_without_extension_rolls_back(self) -> None:
        config = self.extension_config()
        config.migration.extension_ticks = 0
        sim = Simulation(config)
        sim.run()
        self.assertIs(sim.controller.phase, MigrationPhase.ROLLED_BACK)
        self.assertLess(
            sim.controller.last_gate.new_direct_hit_rate, 0.70
        )

    def test_extension_with_extra_capacity_enables_cutover(self) -> None:
        config = self.extension_config()
        sim = Simulation(config)
        sim.run_baseline()
        sim.controller.start_warmup()
        sim.controller.request_extension()
        sim.run_migration()

        self.assertIs(sim.controller.phase, MigrationPhase.CUT_OVER)
        self.assertTrue(sim.controller.extension_used)
        self.assertEqual(
            sim.controller.extended_capacity(),
            325,
        )
        sim.post_cutover_ticks(ticks=2)
        self.assertEqual(sim.new_cluster.capacity, 260)


if __name__ == "__main__":
    unittest.main()
