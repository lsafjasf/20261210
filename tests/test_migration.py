import unittest

from cache_migration import MigrationConfig, MigrationController
from cache_migration.migration import MigrationPhase, TickMetrics


def make_metrics(
    requests: int = 100,
    hits: int = 90,
    new_direct_hits: int = 80,
    errors: int = 0,
    origin_calls: int = 10,
    p99_ms: float = 80.0,
) -> TickMetrics:
    # 101 个样本时 p99 排名为 99，恰好落在尾延迟样本上。
    latencies = [20.0] * 90 + [p99_ms] * 11
    return TickMetrics(
        requests=requests,
        hits=hits,
        new_direct_hits=new_direct_hits,
        errors=errors,
        origin_calls=origin_calls,
        latencies_ms=tuple(latencies),
    )


class GateTest(unittest.TestCase):
    def setUp(self) -> None:
        self.controller = MigrationController(
            MigrationConfig(gate_window_ticks=1),
            baseline_origin_per_tick=10.0,
            baseline_capacity=100,
        )
        self.controller.start_warmup()

    def test_healthy_window_passes_gate(self) -> None:
        self.controller.on_tick(make_metrics())
        result = self.controller.evaluate_gate()
        self.assertTrue(result.passed, result.reasons)

    def test_any_error_fails_gate(self) -> None:
        self.controller.on_tick(make_metrics(errors=1, hits=89))
        result = self.controller.evaluate_gate()
        self.assertFalse(result.passed)
        self.assertTrue(any("zero" in reason for reason in result.reasons))

    def test_hit_rate_below_seventy_percent_fails(self) -> None:
        self.controller.on_tick(make_metrics(hits=60, origin_calls=40))
        result = self.controller.evaluate_gate()
        self.assertFalse(result.passed)
        self.assertTrue(any("hit rate" in reason for reason in result.reasons))

    def test_low_new_direct_hit_rate_fails_even_with_peer_fallback(self) -> None:
        # 总命中率达标，但新集群自身直命中率不足，说明它尚未建立工作集。
        self.controller.on_tick(
            make_metrics(hits=90, new_direct_hits=40)
        )
        result = self.controller.evaluate_gate()
        self.assertFalse(result.passed)
        self.assertTrue(
            any("direct hit rate" in reason for reason in result.reasons)
        )

    def test_p99_above_150ms_fails(self) -> None:
        self.controller.on_tick(make_metrics(p99_ms=180.0))
        result = self.controller.evaluate_gate()
        self.assertFalse(result.passed)
        self.assertTrue(any("p99" in reason for reason in result.reasons))

    def test_origin_above_two_times_baseline_fails(self) -> None:
        self.controller.on_tick(make_metrics(origin_calls=25, hits=75))
        result = self.controller.evaluate_gate()
        self.assertFalse(result.passed)
        self.assertTrue(any("origin" in reason for reason in result.reasons))


class WarmupLifecycleTest(unittest.TestCase):
    def test_extension_adds_ten_ticks_and_twenty_five_percent_capacity(self) -> None:
        config = MigrationConfig(warmup_ticks=60, extension_ticks=10)
        controller = MigrationController(
            config, baseline_origin_per_tick=10.0, baseline_capacity=100
        )
        controller.start_warmup()
        self.assertTrue(controller.request_extension())
        self.assertTrue(controller.extension_used)
        self.assertEqual(controller.extended_capacity(), 125)
        self.assertEqual(controller.reclaim_extra_capacity(), 100)
        self.assertFalse(controller.extra_capacity_used)

    def test_extension_can_only_be_used_once(self) -> None:
        controller = MigrationController(
            MigrationConfig(), baseline_origin_per_tick=1.0, baseline_capacity=10
        )
        controller.start_warmup()
        self.assertTrue(controller.request_extension())
        self.assertFalse(controller.request_extension())

    def test_failed_gate_rolls_back(self) -> None:
        config = MigrationConfig(
            warmup_ticks=2,
            extension_ticks=0,
            gate_window_ticks=1,
            ramp_step=1.0,
        )
        controller = MigrationController(
            config, baseline_origin_per_tick=10.0, baseline_capacity=100
        )
        controller.start_warmup()
        bad = make_metrics(hits=20, errors=3, p99_ms=200.0, origin_calls=50)
        controller.on_tick(bad)
        controller.on_tick(bad)
        self.assertIs(controller.phase, MigrationPhase.ROLLED_BACK)


if __name__ == "__main__":
    unittest.main()
