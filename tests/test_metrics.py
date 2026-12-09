import unittest

from router_migration import MetricsRegistry


class MetricsTest(unittest.TestCase):
    def test_normal_and_queued_latencies_are_tracked_separately(self):
        metrics = MetricsRegistry(p99_limit_ms=200.0, convergence_limit_s=5.0)
        for latency in range(1, 101):
            metrics.record(latency_ms=float(latency), queued=False)
        for latency in range(200, 300):
            metrics.record(latency_ms=float(latency), queued=True)
        report = metrics.snapshot()
        self.assertEqual(report.total, 200)
        self.assertEqual(report.queued, 100)
        self.assertIsNotNone(report.normal_p99_ms)
        self.assertLessEqual(report.normal_p99_ms, 100.0)
        self.assertGreaterEqual(report.queued_p99_ms, 200.0)
        self.assertTrue(report.healthy)

    def test_health_fails_on_misroute_duplicate_or_p99_breach(self):
        metrics = MetricsRegistry(p99_limit_ms=200.0, convergence_limit_s=5.0)
        metrics.record(latency_ms=10.0, queued=False, is_misroute=True)
        self.assertFalse(metrics.snapshot().healthy)

        clean = MetricsRegistry(p99_limit_ms=200.0, convergence_limit_s=5.0)
        clean.record(latency_ms=10.0, queued=False, is_duplicate=True)
        self.assertFalse(clean.snapshot().healthy)

        slow = MetricsRegistry(p99_limit_ms=200.0, convergence_limit_s=5.0)
        slow.record(latency_ms=201.0, queued=False)
        self.assertFalse(slow.snapshot().healthy)

    def test_convergence_breach_is_reported(self):
        metrics = MetricsRegistry(p99_limit_ms=200.0, convergence_limit_s=5.0)
        metrics.record(latency_ms=5.0, queued=False)
        metrics.mark_convergence(6_000.0)
        self.assertFalse(metrics.snapshot().healthy)
        metrics.mark_convergence(4_000.0)
        self.assertTrue(metrics.snapshot().healthy)

    def test_counters_snapshot(self):
        metrics = MetricsRegistry(p99_limit_ms=200.0, convergence_limit_s=5.0)
        metrics.record(latency_ms=1.0, queued=True, is_error=True)
        metrics.record(latency_ms=1.0, queued=False)
        self.assertEqual(
            metrics.counters,
            {"total": 2, "errors": 1, "misroutes": 0, "duplicates": 0, "queued": 1},
        )


if __name__ == "__main__":
    unittest.main()
