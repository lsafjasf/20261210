"""End-to-end handoff tests for connections, leases and requests."""

from __future__ import annotations

import threading
import time
import unittest

from dbswitch import (
    Database,
    DatabaseSwitcher,
    LeaseState,
    Phase,
    StaleGenerationError,
    SwitchLimits,
)
from dbswitch.types import ConnectionState


def _start(fn, *args, **kwargs):
    holder: dict[str, object] = {}

    def target() -> None:
        try:
            holder["value"] = fn(*args, **kwargs)
        except BaseException as exc:  # captured for assertions
            holder["error"] = exc

    thread = threading.Thread(target=target, daemon=True)
    thread.start()
    return thread, holder


class HandoffTest(unittest.TestCase):
    def make_switcher(self, **kwargs):
        old = Database("old", generation=1, epoch=1, writable=True)
        new = Database("new", generation=2, epoch=0, writable=False)
        switcher = DatabaseSwitcher(
            old=old, new=new,
            old_capacity=kwargs.pop("old_capacity", 8),
            new_capacity=kwargs.pop("new_capacity", 8),
            **kwargs,
        )
        return switcher, old, new

    def test_basic_cutover_moves_traffic_and_retires_old_connections(self):
        switcher, old, new = self.make_switcher(old_capacity=4, new_capacity=4)
        first = switcher.request("r1", "a")
        report = switcher.switch()
        second = switcher.request("r2", "b")

        self.assertEqual(first.generation, 1)
        self.assertTrue(report.switched)
        self.assertFalse(report.recovered)
        self.assertLessEqual(report.elapsed_seconds, 5.0)
        self.assertEqual(report.old_connections_retired, 4)
        self.assertEqual(report.new_connections_ready, 4)
        self.assertEqual(second.generation, 2)
        self.assertEqual(second.epoch, 2)
        self.assertEqual(set(old.data()), {"r1"})
        self.assertEqual(set(new.data()), {"r2"})
        snapshot = switcher.snapshot()
        self.assertEqual(snapshot["phase"], "STABLE_NEW")
        self.assertTrue(snapshot["old_pool"].converged)
        self.assertEqual(switcher.fence.dual_write_conflicts(), 0)

    def test_queued_request_is_rebound_instead_of_written_to_old(self):
        switcher, old, new = self.make_switcher(old_capacity=4, new_capacity=4)
        slow_thread, slow_holder = _start(
            switcher.request, "slow", "s", operation_delay=0.2
        )
        time.sleep(0.08)
        switch_thread, switch_holder = _start(switcher.switch)
        time.sleep(0.03)

        queued = switcher.request("queued", "q")
        switch_thread.join(5.0)
        slow_thread.join(5.0)

        self.assertFalse(switch_thread.is_alive())
        self.assertFalse(slow_thread.is_alive())
        report = switch_holder["value"]
        self.assertTrue(report.switched)
        self.assertEqual(slow_holder["value"].generation, 1)
        self.assertEqual(queued.generation, 2)
        self.assertIn("queued", new.data())
        self.assertNotIn("queued", old.data())
        observation = next(
            obs for obs in switcher.observations() if obs.request_id == "queued"
        )
        self.assertTrue(observation.migrated)
        self.assertLess(observation.queue_wait, 1.0)
        self.assertGreaterEqual(report.requests_migrated, 1)

    def test_old_epoch_write_is_rejected_after_cutover(self):
        switcher, old, new = self.make_switcher()
        switcher.request("r1", "a")
        self.assertTrue(switcher.switch().switched)

        with self.assertRaises(StaleGenerationError):
            old.write("late-old", "x", epoch=old.epoch)
        with self.assertRaises(StaleGenerationError):
            new.write("late-new", "x", epoch=1)
        self.assertGreaterEqual(old.rejected_stale_writes, 1)
        self.assertGreaterEqual(new.rejected_stale_writes, 1)

    def test_failed_target_recovers_to_old_and_can_retry(self):
        old = Database("old", generation=1)
        new = Database(
            "new", generation=2, epoch=0, writable=False, reachable=False
        )
        switcher = DatabaseSwitcher(
            old=old, new=new, old_capacity=4, new_capacity=4
        )
        switcher.request("before", "v1")

        rollback = switcher.switch()
        self.assertFalse(rollback.switched)
        self.assertTrue(rollback.recovered)
        self.assertIn("health", (rollback.failure_reason or ""))
        self.assertEqual(switcher.phase, Phase.STABLE_OLD)

        after = switcher.request("after", "v2")
        self.assertEqual(after.generation, 1)

        new.set_reachable(True)
        retry = switcher.switch()
        self.assertTrue(retry.switched)
        on_new = switcher.request("retry", "v3")
        self.assertEqual(on_new.generation, 2)
        self.assertEqual(set(old.data()), {"before", "after"})
        self.assertEqual(set(new.data()), {"retry"})

    def test_concurrent_same_request_has_one_mutation(self):
        switcher, old, new = self.make_switcher(old_capacity=8, new_capacity=8)
        barrier = threading.Barrier(16)
        receipts: list = []
        errors: list[BaseException] = []
        lock = threading.Lock()

        def call() -> None:
            barrier.wait()
            try:
                receipt = switcher.request("same-key", "same-value")
                with lock:
                    receipts.append(receipt)
            except BaseException as exc:  # pragma: no cover - asserted below
                with lock:
                    errors.append(exc)

        threads = [threading.Thread(target=call) for _ in range(16)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(10.0)

        self.assertEqual(errors, [])
        self.assertEqual(len(receipts), 16)
        self.assertEqual(len(set(receipts)), 1)
        self.assertEqual(old.apply_count, 1)
        self.assertEqual(new.apply_count, 0)
        self.assertEqual(switcher.fence.unique_keys(), 1)
        self.assertEqual(switcher.fence.dual_write_conflicts(), 0)

    def test_connections_leases_and_requests_converge_under_load(self):
        switcher, old, new = self.make_switcher(old_capacity=8, new_capacity=8)
        errors: list[BaseException] = []

        def worker(index: int) -> None:
            try:
                switcher.request(f"conv-{index}", f"v{index}",
                                 operation_delay=0.02)
            except BaseException as exc:  # pragma: no cover - asserted below
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,))
                   for i in range(40)]
        for thread in threads:
            thread.start()
        time.sleep(0.12)
        report = switcher.switch()
        for thread in threads:
            thread.join(10.0)

        self.assertEqual(errors, [])
        self.assertTrue(report.switched)
        snapshot = switcher.snapshot()
        self.assertEqual(snapshot["phase"], "STABLE_NEW")
        self.assertEqual(snapshot["active_old_leases"], 0)
        self.assertEqual(snapshot["pending_requests"], 0)
        self.assertEqual(switcher.leases.pending_count(), 0)
        self.assertTrue(snapshot["old_pool"].converged)
        self.assertEqual(snapshot["old_pool"].closed, 8)
        self.assertEqual(snapshot["new_pool"].ready, 8)
        self.assertEqual(len(old.data()) + len(new.data()), 40)

    def test_slow_transaction_aborts_switch_and_queued_recovers_on_old(self):
        limits = SwitchLimits(
            drain_timeout_seconds=0.1, max_queue_seconds=1.0
        )
        switcher, old, new = self.make_switcher(
            old_capacity=4, new_capacity=4, limits=limits
        )
        slow_thread, slow_holder = _start(
            switcher.request, "slow-abort", "s", operation_delay=0.4
        )
        time.sleep(0.05)
        switch_thread, switch_holder = _start(switcher.switch)
        time.sleep(0.03)

        recovered = switcher.request(
            "q-recover", "q", operation_delay=0.02
        )
        switch_thread.join(5.0)
        slow_thread.join(5.0)

        rollback = switch_holder["value"]
        self.assertFalse(rollback.switched)
        self.assertTrue(rollback.recovered)
        self.assertLess(rollback.elapsed_seconds, 2.0)
        self.assertEqual(switcher.phase, Phase.STABLE_OLD)
        self.assertEqual(recovered.generation, 1)
        self.assertIn("q-recover", old.data())
        observation = next(
            obs for obs in switcher.observations()
            if obs.request_id == "q-recover"
        )
        self.assertFalse(observation.migrated)
        self.assertEqual(switcher.request_failure_ratio, 0.0)
        self.assertEqual(switcher.snapshot()["pending_requests"], 0)
        self.assertEqual(slow_holder["value"].generation, 1)
        self.assertEqual(switcher.leases.pending_count(), 0)

    def test_unconfirmed_release_blocks_cutover_until_confirmed(self):
        limits = SwitchLimits(drain_timeout_seconds=0.05)
        switcher, old, new = self.make_switcher(
            old_capacity=2, new_capacity=2, limits=limits
        )
        old.writable = False  # force the old write to fail after lease issue

        with self.assertRaises(StaleGenerationError):
            switcher.request("bad-req", "v")

        pending = [
            lease for lease in switcher.leases.all_leases()
            if lease.state is LeaseState.RELEASE_PENDING
        ]
        self.assertEqual(len(pending), 1)
        lease_id = pending[0].lease_id
        self.assertEqual(
            switcher.snapshot()["old_pool"].release_pending, 1
        )

        spare = switcher.old_pool.acquire()
        self.assertIsNot(spare.state, ConnectionState.RELEASE_PENDING)
        switcher.old_pool.release(spare.connection_id, release_confirmed=True)

        rollback = switcher.switch()
        self.assertTrue(rollback.recovered)
        self.assertFalse(rollback.switched)
        self.assertEqual(switcher.phase, Phase.STABLE_OLD)

        # The quarantined old lease is still unusable until explicitly confirmed.
        switcher.confirm_release(lease_id)
        retried = switcher.switch()
        self.assertTrue(retried.switched)
        self.assertEqual(switcher.phase, Phase.STABLE_NEW)
        self.assertEqual(
            switcher.snapshot()["old_pool"].release_pending, 0
        )


if __name__ == "__main__":
    unittest.main()
