import unittest

from session_migration.models import SessionRecord, Snapshot
from session_migration.retention import RetentionQueue
from session_migration.store import SessionStore
from session_migration.transport import InProcessTransport, TransportError


class TransportTest(unittest.TestCase):
    def test_snapshot_json_roundtrip(self) -> None:
        transport = InProcessTransport(latency_s=0.0)
        snapshot = Snapshot(
            migration_id="m",
            source_instance_id="a",
            cursor_seq=2,
            created_ns=123,
            sessions=[SessionRecord("sess-1", "user-1").to_dict()],
        )
        received: list[dict] = []
        copied = transport.send_snapshot(snapshot, received.append)

        self.assertEqual(copied, None)  # handler is append; return value is None
        self.assertEqual(len(received), 1)
        self.assertEqual(received[0]["migration_id"], "m")
        self.assertEqual(transport.json_roundtrips, 1)
        self.assertGreater(transport.snapshot_bytes, 0)

    def test_flaky_snapshot_fails_once(self) -> None:
        transport = InProcessTransport(flaky_transport=True)
        snapshot = Snapshot("m", "a", 0, 1, [])
        target = SessionStore("b")

        with self.assertRaises(TransportError):
            transport.send_snapshot(snapshot, lambda data: target.load_snapshot(Snapshot.from_dict(data)))
        copied = transport.send_snapshot(
            snapshot,
            lambda data: target.load_snapshot(Snapshot.from_dict(data)),
        )

        self.assertEqual(copied, 0)
        self.assertEqual(transport.snapshot_attempts, 2)
        self.assertEqual(transport.transport_failures, 1)
        self.assertEqual(transport.json_roundtrips, 1)

    def test_duplicate_operation_delivery_is_deduplicated(self) -> None:
        transport = InProcessTransport(duplicate_deliveries=2)
        source = SessionStore("a")
        record = SessionRecord("sess-1", "user-1")
        source.seed(record)
        _, operation = source.heartbeat("sess-1", now_ns=9)
        replica = SessionStore("b")
        replica.load_snapshot(source.snapshot("m"))

        applied = transport.send_operation(operation, replica.apply_operation)

        self.assertTrue(applied)
        self.assertEqual(replica.read("sess-1").heartbeat_count, 1)
        self.assertEqual(transport.delivered_operations, 1)
        self.assertEqual(transport.duplicate_deliveries_seen, 2)


class RetentionTest(unittest.TestCase):
    def test_item_remains_before_30_minutes_and_reaps_after(self) -> None:
        queue = RetentionQueue(delay_s=1800)
        store = SessionStore("a")
        store.seed(SessionRecord("sess-old", "user-old"))
        base = 1_000_000_000_000
        queue.schedule("sess-old", "a", 1024, now_ns=base)

        before = queue.reap_due(base + 1800 * 1_000_000_000 - 1, store)
        self.assertEqual(before.removed, [])
        self.assertEqual(store.count(), 1)
        self.assertEqual(queue.pending_count(), 1)

        after = queue.reap_due(base + 1800 * 1_000_000_000, store)
        self.assertEqual(after.removed, ["sess-old"])
        self.assertEqual(after.removed_bytes, 1024)
        self.assertEqual(store.count(), 0)
        self.assertEqual(queue.pending_count(), 0)

    def test_reap_without_store_reports_ids(self) -> None:
        queue = RetentionQueue(delay_s=1)
        queue.schedule("sess-x", "a", 10, now_ns=0, delay_s=1)
        batch = queue.reap_due(2_000_000_000)
        self.assertEqual(batch.removed, ["sess-x"])
        self.assertEqual(batch.removed_bytes, 10)


if __name__ == "__main__":
    unittest.main()
