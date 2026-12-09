"""Invariant tests: monotonicity, zero skips, single writer, legacy TTL."""

from __future__ import annotations

import unittest

from src.consumer import SimulatedConsumer
from src.coordinator import Phase, TakeoverCoordinator
from src.old_group import LegacyExpiredError, LegacyGroup, LegacyState
from src.position_store import (
    BeyondHighWatermarkError,
    ConflictError,
    FencedError,
    PositionStore,
    RegressionError,
    SkipError,
)


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def make_cluster(clock=None, high_watermark=2_000_000):
    clock = clock or FakeClock()
    legacy = LegacyGroup("g", clock)
    store = PositionStore()
    store.set_high_watermark(0, high_watermark)
    coordinator = TakeoverCoordinator("g", 0, legacy, store)
    return legacy, store, coordinator


class CommitValidationTest(unittest.TestCase):
    def setUp(self):
        self.store = PositionStore()
        self.store.set_high_watermark(0, 1000)
        self.store.init_from_legacy("g", 0, offset=100, epoch=2)

    def test_advance_and_hold(self):
        pos = self.store.commit("g", 0, 2, expected=100, new_offset=110, consumed=10)
        self.assertEqual(pos.offset, 110)
        pos = self.store.commit("g", 0, 2, expected=110, new_offset=110, consumed=0)
        self.assertEqual(pos.offset, 110)

    def test_regression_rejected(self):
        with self.assertRaises(RegressionError):
            self.store.commit("g", 0, 2, expected=100, new_offset=90, consumed=0)

    def test_skip_rejected(self):
        with self.assertRaises(SkipError):
            self.store.commit("g", 0, 2, expected=100, new_offset=120, consumed=10)

    def test_conflict_rejected(self):
        with self.assertRaises(ConflictError):
            self.store.commit("g", 0, 2, expected=99, new_offset=110, consumed=11)

    def test_stale_epoch_fenced(self):
        with self.assertRaises(FencedError):
            self.store.commit("g", 0, 1, expected=100, new_offset=110, consumed=10)

    def test_beyond_high_watermark_rejected(self):
        with self.assertRaises(BeyondHighWatermarkError):
            self.store.commit("g", 0, 2, expected=100, new_offset=1001, consumed=901)

    def test_idempotent_replay(self):
        self.store.commit("g", 0, 2, expected=100, new_offset=110, consumed=10)
        pos = self.store.commit("g", 0, 2, expected=100, new_offset=110, consumed=10)
        self.assertEqual(pos.offset, 110)


class TakeoverInvariantTest(unittest.TestCase):
    def test_positions_only_advance_or_hold_across_switch(self):
        _, _, coordinator = make_cluster()
        consumer = SimulatedConsumer(
            coordinator, log_size=200_000, batch_size=500, crash_probability=0.002, seed=11
        )
        consumer.run_until(50_000)
        coordinator.takeover()
        consumer.run_until(200_000)
        trace = consumer.metrics.position_trace
        self.assertTrue(trace)
        self.assertTrue(all(b >= a for a, b in zip(trace, trace[1:])))

    def test_zero_skips_across_switch(self):
        _, _, coordinator = make_cluster()
        consumer = SimulatedConsumer(
            coordinator, log_size=120_000, batch_size=500, crash_probability=0.0, seed=3
        )
        consumer.run_until(30_000)
        coordinator.takeover()
        consumer.run_until(120_000)
        trace = consumer.metrics.position_trace
        for previous, current in zip(trace, trace[1:]):
            self.assertIn(current - previous, (0, 500))

    def test_single_writer_after_takeover(self):
        legacy, store, coordinator = make_cluster()
        consumer = SimulatedConsumer(coordinator, log_size=10_000, batch_size=100)
        consumer.run_until(5_000)
        coordinator.takeover()
        with self.assertRaises(FencedError):
            legacy.commit(0, 6_000)
        with self.assertRaises(FencedError):
            store.commit("g", 0, 1, expected=5_000, new_offset=5_100, consumed=100)
        consumer.run_until(10_000)
        self.assertEqual(coordinator.query().offset, 10_000)
        self.assertEqual(coordinator.query().source, "new-store")

    def test_rollback_fences_new_store(self):
        legacy, store, coordinator = make_cluster()
        consumer = SimulatedConsumer(coordinator, log_size=10_000, batch_size=100)
        consumer.run_until(4_000)
        coordinator.takeover()
        consumer.run_until(6_000)
        coordinator.rollback()
        with self.assertRaises(FencedError):
            store.commit("g", 0, 2, expected=6_000, new_offset=6_100, consumed=100)
        legacy.commit(0, 6_100)
        self.assertEqual(legacy.snapshot(0)[0], 6_100)

    def test_legacy_hard_ttl(self):
        clock = FakeClock()
        legacy, _, coordinator = make_cluster(clock=clock)
        consumer = SimulatedConsumer(coordinator, log_size=1_000, batch_size=100)
        consumer.run_until(500)
        coordinator.takeover()
        self.assertEqual(legacy.state, LegacyState.SEALED)
        clock.advance(15 * 60 - 1)
        self.assertEqual(legacy.state, LegacyState.SEALED)
        clock.advance(1)
        self.assertEqual(legacy.state, LegacyState.EXPIRED)
        with self.assertRaises(LegacyExpiredError):
            legacy.commit(0, 600)
        self.assertEqual(coordinator.phase, Phase.DONE)


if __name__ == "__main__":
    unittest.main()
