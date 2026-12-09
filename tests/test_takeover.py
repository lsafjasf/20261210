"""SLO and state-machine tests for the primary-takeover simulation."""

import unittest

from sim.coordinator import Phase
from sim.engine import Simulation
from sim.instance import DatabaseInstance, StaleEpochError
from sim.ledger import BoundedQueue, CommitLedger, LedgerState
from sim.clock import Clock


class TakeoverSloTest(unittest.TestCase):
    def test_all_slos_under_continuous_write_load(self) -> None:
        report = Simulation(seed=7).run()
        report.assert_slos()
        self.assertEqual(report.lost_committed_writes, 0)
        self.assertEqual(report.duplicate_effects, 0)
        self.assertLess(report.takeover_seconds, 5.0)
        self.assertLessEqual(report.critical_p99, 0.200)

    def test_s1_zero_loss_with_network_faults(self) -> None:
        report = Simulation(network_fault_p=0.05, seed=11).run()
        report.assert_slos()
        self.assertEqual(report.lost_committed_writes, 0)

    def test_s2_connect_failure_budget(self) -> None:
        report = Simulation(network_fault_p=0.1, seed=42).run()
        self.assertLess(report.connect_fail_ratio, 0.001)

    def test_s3_takeover_within_five_seconds(self) -> None:
        report = Simulation().run()
        self.assertLessEqual(report.takeover_seconds, 5.0)

    def test_s4_queue_deadline_fast_fails(self) -> None:
        report = Simulation(freeze_seconds=3.0, duration=20.0).run()
        self.assertGreater(report.queue_timeouts, 0)
        self.assertLessEqual(report.max_queue_wait, 2.0 + 1e-9)
        self.assertEqual(report.lost_committed_writes, 0)

    def test_s5_throughput_dip_bounded(self) -> None:
        report = Simulation().run()
        self.assertGreaterEqual(report.throughput_min_ratio, 0.85)

    def test_s6_critical_p99_under_load(self) -> None:
        report = Simulation(writes_per_second=800.0, seed=99).run()
        report.assert_slos()
        self.assertLessEqual(report.critical_p99, 0.200)

    def test_long_connections_migrate_transparently(self) -> None:
        report = Simulation(long_connections=10000).run()
        self.assertEqual(report.migrated_connections, 10000)
        self.assertEqual(report.rebinds, 0)


class RollbackTest(unittest.TestCase):
    def test_prepare_failure_rolls_back_without_epoch_change(self) -> None:
        report = Simulation(fail_phase=Phase.PREPARING).run()
        self.assertGreater(report.successful_writes, 0)
        self.assertEqual(report.lost_committed_writes, 0)


class FencingTest(unittest.TestCase):
    def test_stale_epoch_writes_are_rejected(self) -> None:
        db = DatabaseInstance(name="db", epoch=1)
        db.write(key=1, epoch=1, lsn=1)
        db.fence()
        db.promote(new_epoch=2)
        with self.assertRaises(StaleEpochError):
            db.write(key=2, epoch=1, lsn=2)
        self.assertTrue(db.write(key=3, epoch=2, lsn=3))

    def test_idempotent_replay_dedups(self) -> None:
        db = DatabaseInstance(name="db", epoch=1)
        self.assertTrue(db.write(key=7, epoch=1, lsn=7))
        self.assertFalse(db.write(key=7, epoch=1, lsn=7))
        self.assertEqual(db.committed_keys(), {7})


class LedgerTest(unittest.TestCase):
    def test_ledger_state_machine(self) -> None:
        ledger = CommitLedger()
        ledger.open(1, now=0.0)
        ledger.mark_replaying(1)
        self.assertEqual(ledger.get(1).state, LedgerState.REPLAYING)
        ledger.mark_committed(1)
        self.assertEqual(ledger.committed_keys(), {1})

    def test_bounded_queue_expires_at_deadline(self) -> None:
        clock = Clock()
        queue = BoundedQueue(max_wait=2.0, clock_now=lambda: clock.now)
        queue.put(1)
        clock.advance(2.0)
        self.assertEqual(queue.expire(), [1])
        self.assertEqual(queue.timeouts, 1)
        self.assertEqual(len(queue), 0)


if __name__ == "__main__":
    unittest.main()
