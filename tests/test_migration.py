import unittest
from concurrent.futures import ThreadPoolExecutor
import threading

from session_migration.migration import MigrationCoordinator, MigrationError, MigrationConfig
from session_migration.memory import MemoryMeter
from session_migration.models import LoginRequest, SessionRecord
from session_migration.retention import RetentionQueue
from session_migration.transport import InProcessTransport


def make_coordinator(seed_count: int = 20, flaky: bool = False, latency: float = 0.0):
    transport = InProcessTransport(latency_s=latency, flaky_transport=flaky)
    coordinator = MigrationCoordinator(
        MigrationConfig(migration_id="test-migration"),
        transport=transport,
        retention=RetentionQueue(1800.0),
        meter=MemoryMeter(),
    )
    base = 1_700_000_000_000_000_000
    for index in range(seed_count):
        coordinator.source.seed(
            SessionRecord(
                session_id=f"sess-{index:03d}",
                identity_id=f"user-{index}",
                request_id=f"seed-{index}",
                login_key=f"seed-key-{index}",
                generation=1,
                roles=("user",),
                created_at_ns=base + index,
                updated_at_ns=base + index,
                payload="p" * 64,
            )
        )
    return coordinator


class MigrationCoordinatorTest(unittest.TestCase):
    def test_snapshot_cutover_retention_and_checksum(self) -> None:
        coordinator = make_coordinator(50)
        try:
            result = coordinator.migrate(1_700_000_000_000_000_000)

            self.assertEqual(result["sessions_copied"], 50)
            self.assertTrue(result["checksum_match"])
            self.assertEqual(result["phase"], "active_target")
            self.assertEqual(result["retention_scheduled_count"], 50)
            self.assertLess(result["elapsed_s"], 10.0)
            self.assertTrue(all(result["checks"].values()))
            self.assertEqual(coordinator.active, coordinator.target)
            self.assertEqual(coordinator.retention.pending_count(), 50)
        finally:
            coordinator.close()

    def test_concurrent_heartbeats_remain_ordered_and_replicated(self) -> None:
        coordinator = make_coordinator(100)
        try:
            coordinator.migrate()

            def worker(worker_index: int) -> None:
                for index in range(worker_index, 100, 8):
                    coordinator.heartbeat(f"sess-{index:03d}")

            with ThreadPoolExecutor(max_workers=8) as executor:
                list(executor.map(worker, range(8)))
            coordinator.drain_replication()

            self.assertTrue(coordinator.fingerprints_match())
            for index in range(100):
                session_id = f"sess-{index:03d}"
                self.assertEqual(coordinator.source.read(session_id).heartbeat_count, 1)
                self.assertEqual(coordinator.target.read(session_id).heartbeat_count, 1)
        finally:
            coordinator.close()

    def test_concurrent_duplicate_login_has_one_session(self) -> None:
        coordinator = make_coordinator(10)
        try:
            coordinator.migrate()
            barrier = threading.Barrier(16)
            outcomes = []
            lock = threading.Lock()

            def login(_index: int) -> None:
                barrier.wait(timeout=5)
                outcome = coordinator.login(
                    LoginRequest(
                        request_id="shared-request",
                        login_key="shared-key",
                        identity_id="shared-user",
                        generation=2,
                    )
                )
                with lock:
                    outcomes.append(outcome)

            with ThreadPoolExecutor(max_workers=16) as executor:
                list(executor.map(login, range(16)))
            coordinator.drain_replication()

            self.assertEqual(sum(outcome.created for outcome in outcomes), 1)
            self.assertEqual(sum(outcome.replayed for outcome in outcomes), 15)
            self.assertEqual(coordinator.source.count(), 11)
            self.assertEqual(coordinator.target.count(), 11)
            self.assertTrue(coordinator.fingerprints_match())
            self.assertEqual(coordinator.target.read(outcomes[0].session.session_id).generation, 2)
        finally:
            coordinator.close()

    def test_rollback_reads_replicated_probe_within_limit(self) -> None:
        coordinator = make_coordinator(5)
        try:
            coordinator.migrate()
            probe_id = "case:rollback-probe"
            coordinator.login(
                LoginRequest(
                    request_id="probe-request",
                    login_key="probe-key",
                    identity_id="probe-user",
                    generation=1,
                    session_id=probe_id,
                )
            )
            coordinator.heartbeat(probe_id)
            coordinator.drain_replication()

            rollback = coordinator.rollback(probe_id)

            self.assertEqual(rollback["phase"], "active_source")
            self.assertLess(rollback["read_delay_s"], 5.0)
            self.assertTrue(rollback["checks"]["rollback_read_new_session_within_5s"])
            self.assertEqual(rollback["source_session_count"], 6)
            self.assertEqual(rollback["target_session_count"], 6)
            self.assertTrue(coordinator.fingerprints_match())
            self.assertEqual(coordinator.active, coordinator.source)
        finally:
            coordinator.close()

    def test_rollback_rejects_divergent_replicas(self) -> None:
        coordinator = make_coordinator(2)
        try:
            coordinator.migrate()
            coordinator.target.heartbeat("sess-000")
            with self.assertRaises(MigrationError):
                coordinator.rollback()
        finally:
            coordinator.close()

    def test_flaky_snapshot_retries_and_passes(self) -> None:
        coordinator = make_coordinator(8, flaky=True)
        try:
            result = coordinator.migrate()
            self.assertEqual(coordinator.cutover_retries, 1)
            self.assertEqual(coordinator.transport.snapshot_attempts, 2)
            self.assertTrue(result["checks"]["no_migration_error"])
            self.assertTrue(coordinator.fingerprints_match())
        finally:
            coordinator.close()


if __name__ == "__main__":
    unittest.main()
