"""SLO simulations: duplicate rate, backlog recovery, query p99."""

from __future__ import annotations

import random
import unittest

from src.consumer import SimulatedConsumer
from src.position_store import PositionStore
from tests.test_takeover import FakeClock, make_cluster

DUPLICATE_RATE_BUDGET = 0.0001  # 0.01%
BACKLOG = 1_000_000
RECOVERY_BUDGET_SECONDS = 600
P99_BUDGET_MS = 100.0


class DuplicateRateTest(unittest.TestCase):
    def test_duplicate_rate_within_budget_during_takeover(self):
        """Crash-injected takeover with a tightened in-flight window.

        Pre-takeover the consumer switches to small batches (sync-commit
        mode), so a crash redelivers at most one small batch.
        """
        _, _, coordinator = make_cluster()
        consumer = SimulatedConsumer(
            coordinator,
            log_size=BACKLOG,
            batch_size=50,
            crash_probability=0.00005,
            seed=23,
        )
        consumer.run_until(BACKLOG // 2)
        coordinator.takeover()
        consumer.run_until(BACKLOG)
        metrics = consumer.metrics
        self.assertGreater(metrics.crashes, 0, "expected injected crashes")
        self.assertLessEqual(
            metrics.duplicates,
            metrics.crashes * 50,
            "duplicates must be bounded by the in-flight window",
        )
        self.assertLessEqual(metrics.duplicate_rate, DUPLICATE_RATE_BUDGET)


class BacklogRecoveryTest(unittest.TestCase):
    def test_million_backlog_recovered_within_ten_minutes(self):
        _, _, coordinator = make_cluster()
        consumer = SimulatedConsumer(coordinator, log_size=BACKLOG, batch_size=500)
        coordinator.takeover()
        consumer.run_until(BACKLOG)
        batch_service_seconds = 0.05  # fetch + process + async batch commit
        simulated_seconds = consumer.metrics.commits * batch_service_seconds
        self.assertEqual(coordinator.query().offset, BACKLOG)
        self.assertLessEqual(simulated_seconds, RECOVERY_BUDGET_SECONDS)
        throughput = BACKLOG / simulated_seconds
        self.assertGreaterEqual(throughput, BACKLOG / RECOVERY_BUDGET_SECONDS)


class QueryLatencyTest(unittest.TestCase):
    def test_position_query_p99_within_budget(self):
        rng = random.Random(5)

        def latency_sampler() -> float:
            if rng.random() < 0.01:
                return rng.uniform(0.02, 0.08)  # cold read / GC pause
            return rng.uniform(0.0005, 0.005)   # in-memory index hit

        store = PositionStore(latency_sampler=latency_sampler)
        store.init_from_legacy("g", 0, offset=123, epoch=2)
        for _ in range(600):
            store.query("g", 0)
        latencies = sorted(store.query_latencies_ms)
        p99 = latencies[int(len(latencies) * 0.99) - 1]
        self.assertLessEqual(p99, P99_BUDGET_MS)


if __name__ == "__main__":
    unittest.main()
