import os
import tempfile
import unittest

from batchisolation.dedup import DedupeLog, SqlitePayloadSink


class DedupeTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp.name, "dedupe.db")
        self.sink = SqlitePayloadSink()

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_duplicate_delivery_is_suppressed(self) -> None:
        log = DedupeLog(self.db_path)
        first = log.deliver_batch(
            [("m1", b"a"), ("m2", b"b")], self.sink
        )
        self.assertEqual((first.delivered, first.duplicates), (2, 0))

        # Replay the exact same messages: zero new side effects.
        second = log.deliver_batch(
            [("m1", b"a"), ("m2", b"b"), ("m3", b"c")], self.sink
        )
        self.assertEqual((second.delivered, second.duplicates), (1, 2))
        self.assertEqual(log.delivered_count(), 3)
        self.assertEqual(log.get_payload("m1"), b"a")
        log.close()

    def test_restart_preserves_dedupe_state_exactly_once(self) -> None:
        log = DedupeLog(self.db_path)
        log.deliver_batch([("m1", b"a"), ("m2", b"b")], self.sink)
        log.close()

        # Simulate a process restart by reopening the database file.
        restarted = DedupeLog(self.db_path)
        report = restarted.deliver_batch(
            [("m1", b"a"), ("m2", b"b"), ("m3", b"c")], self.sink
        )
        self.assertEqual((report.delivered, report.duplicates), (1, 2))
        self.assertEqual(restarted.delivered_count(), 3)
        self.assertEqual(restarted.get_payload("m2"), b"b")
        restarted.close()

    def test_sink_failure_rolls_back_marker_and_payload(self) -> None:
        class ExplodingSink(SqlitePayloadSink):
            def deliver(self, conn, message_id, payload):
                super().deliver(conn, message_id, payload)
                if message_id == "m2":
                    raise RuntimeError("boom")

        log = DedupeLog(self.db_path)
        with self.assertRaises(RuntimeError):
            log.deliver_batch(
                [("m1", b"a"), ("m2", b"b")], ExplodingSink()
            )
        # Whole transaction rolled back: nothing half-delivered.
        self.assertEqual(log.delivered_count(), 0)
        self.assertIsNone(log.get_payload("m1"))

        # Retry after the failure delivers both messages exactly once.
        report = log.deliver_batch(
            [("m1", b"a"), ("m2", b"b")], self.sink
        )
        self.assertEqual(report.delivered, 2)
        log.close()

    def test_healthy_messages_survive_crash_between_batches(self) -> None:
        log = DedupeLog(self.db_path)
        log.deliver_batch([(f"m{i}", bytes([i])) for i in range(10)], self.sink)
        log.close()

        restarted = DedupeLog(self.db_path)
        # Full replay after crash: every message still present, no dup effects.
        report = restarted.deliver_batch(
            [(f"m{i}", bytes([i])) for i in range(15)], self.sink
        )
        self.assertEqual((report.delivered, report.duplicates), (5, 10))
        for i in range(15):
            self.assertEqual(restarted.get_payload(f"m{i}"), bytes([i]))
        restarted.close()


if __name__ == "__main__":
    unittest.main()
