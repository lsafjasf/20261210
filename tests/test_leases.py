"""Lease fence and hard-limit tests.

These tests pin the core safety invariant: an old lease/connection whose
release is not confirmed can never be reused or migrated.
"""

from __future__ import annotations

import dataclasses
import unittest

from dbswitch import (
    ConnectionPool,
    LeaseManager,
    LeaseReuseError,
    LeaseState,
    SwitchLimits,
)
from dbswitch.types import ConnectionState


class ConfirmedReleaseTest(unittest.TestCase):
    def test_limits_enforce_hard_budgets_and_are_frozen(self) -> None:
        limits = SwitchLimits()
        self.assertEqual(limits.max_failure_ratio, 0.001)
        self.assertEqual(limits.max_switch_seconds, 5.0)
        self.assertEqual(limits.max_queue_seconds, 1.0)
        self.assertEqual(limits.min_throughput_ratio, 0.80)

        with self.assertRaises(ValueError):
            SwitchLimits(max_failure_ratio=0.01)
        with self.assertRaises(ValueError):
            SwitchLimits(max_switch_seconds=6.0)
        with self.assertRaises(ValueError):
            SwitchLimits(max_queue_seconds=1.5)
        with self.assertRaises(ValueError):
            SwitchLimits(min_throughput_ratio=0.5)
        with self.assertRaises(ValueError):
            SwitchLimits(
                max_queue_seconds=0.1,
                drain_timeout_seconds=0.8,
            )

        with self.assertRaises(dataclasses.FrozenInstanceError):
            limits.max_queue_seconds = 2.0  # type: ignore[misc]

    def test_pending_release_connection_is_quarantined(self) -> None:
        pool = ConnectionPool(name="old", generation=1, capacity=2)
        pool.warm()
        lease_manager = LeaseManager()

        quarantined = pool.acquire()
        lease = lease_manager.issue(
            request_id="req-1",
            generation=1,
            connection_id=quarantined.connection_id,
        )
        pool.bind(quarantined.connection_id, lease.lease_id)

        lease_manager.begin_release(lease.lease_id, confirmed=False)
        pool.release(quarantined.connection_id, release_confirmed=False)

        self.assertIs(lease.state, LeaseState.RELEASE_PENDING)
        self.assertIs(quarantined.state, ConnectionState.RELEASE_PENDING)
        self.assertEqual(lease_manager.active_count(1), 1)
        self.assertEqual(lease_manager.pending_count(), 1)
        snapshot = pool.snapshot()
        self.assertEqual(snapshot.release_pending, 1)
        self.assertEqual(snapshot.ready, 1)

        # Acquisition only sees READY connections: the quarantined one is
        # skipped and the spare connection is handed out.
        other = pool.acquire()
        self.assertNotEqual(other.connection_id, quarantined.connection_id)
        pool.release(other.connection_id, release_confirmed=True)

    def test_unconfirmed_lease_cannot_be_migrated_until_confirmed(self) -> None:
        pool = ConnectionPool(name="old", generation=1, capacity=1)
        pool.warm()
        lease_manager = LeaseManager()

        connection = pool.acquire()
        lease = lease_manager.issue(
            request_id="req-2",
            generation=1,
            connection_id=connection.connection_id,
        )
        pool.bind(connection.connection_id, lease.lease_id)
        lease_manager.begin_release(lease.lease_id, confirmed=False)
        pool.release(connection.connection_id, release_confirmed=False)

        with self.assertRaises(LeaseReuseError):
            lease_manager.migrate(
                lease.lease_id,
                new_generation=2,
                new_connection_id="new-2-1",
            )

        # Confirming the release frees both the lease and the connection.
        pool.confirm_release(connection.connection_id)
        lease_manager.confirm_release(lease.lease_id)
        self.assertIs(lease.state, LeaseState.RELEASED)
        self.assertIs(connection.state, ConnectionState.READY)

        successor = lease_manager.migrate(
            lease.lease_id,
            new_generation=2,
            new_connection_id="new-2-1",
        )
        self.assertIs(lease.state, LeaseState.MIGRATED)
        self.assertEqual(lease.migrated_to, successor.lease_id)
        self.assertEqual(successor.generation, 2)
        self.assertEqual(lease_manager.migrated_total, 1)

        # A migrated lease is an audit record and can never be released/reused.
        from dbswitch import LeaseError

        with self.assertRaises(LeaseError):
            lease_manager.begin_release(lease.lease_id, confirmed=True)


if __name__ == "__main__":
    unittest.main()
