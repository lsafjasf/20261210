"""Unit-level contract tests: framing, idempotency and crash repair."""

import json
import os
import struct
import unittest

from failvis import (
    CommitAck,
    CommitFailed,
    PersistentStore,
    WriteRejected,
)

from .support import fresh_dir, payload


class HappyPathTest(unittest.TestCase):
    def test_commit_is_durable_and_readable(self):
        store = PersistentStore(fresh_dir("fv-unit-")).open()
        try:
            ack = store.commit("k1", b"durable-payload")
            self.assertIsInstance(ack, CommitAck)
            self.assertEqual(ack.write_id, "k1")
            self.assertEqual(store.read("k1"), b"durable-payload")
            self.assertIn("k1", store.confirmed_records())
        finally:
            store.close()

    def test_dedup_key_is_idempotent(self):
        store = PersistentStore(fresh_dir("fv-unit-")).open()
        try:
            first = store.commit("idem-1", b"a", dedup_key="request-42")
            second = store.commit("idem-2", b"b", dedup_key="request-42")
            self.assertEqual(first.write_id, "idem-1")
            self.assertEqual(second.write_id, "idem-1")
            self.assertEqual(store.read("idem-1"), b"a")
            self.assertFalse(store.contains("idem-2"))
        finally:
            store.close()


class FaultContractTest(unittest.TestCase):
    def test_failed_write_never_succeeds_and_is_attributed(self):
        store = PersistentStore(fresh_dir("fv-unit-")).open()
        try:
            store.pause_recovery()
            store.inject_fault("bad")
            with self.assertRaises(CommitFailed) as ctx:
                store.commit("bad", payload("bad"))
            exc = ctx.exception
            self.assertEqual(exc.write_id, "bad")
            self.assertTrue(exc.event_id.startswith("fault-"))
            self.assertEqual(exc.reason, "injected directed flush failure")
            self.assertFalse(store.contains("bad"))
            self.assertTrue(store.degraded)

            with self.assertRaises(WriteRejected) as rejected:
                store.commit("during-degraded", b"x")
            self.assertEqual(rejected.exception.write_id, "during-degraded")
            self.assertEqual(rejected.exception.event_id, exc.event_id)

            store.resume_recovery()
            self.assertTrue(store.wait_recovered(5.0))
            self.assertFalse(store.degraded)
            self.assertFalse(store.contains("bad"))

            store.commit("good", b"visible")
            self.assertEqual(store.read("good"), b"visible")
        finally:
            store.close()

    def test_back_to_back_faults_keep_distinct_attribution(self):
        store = PersistentStore(fresh_dir("fv-b2b-")).open()
        try:
            store.inject_count_faults(["f1", "f2", "f3"])
            observed = []
            for write_id in ("f1", "f2", "f3"):
                while True:
                    try:
                        store.commit(write_id, payload(write_id))
                    except CommitFailed as exc:
                        observed.append((exc.write_id, exc.event_id))
                        break
                    except WriteRejected:
                        store.wait_healthy(5.0)
                store.wait_healthy(5.0)
            self.assertEqual([item[0] for item in observed], ["f1", "f2", "f3"])
            self.assertEqual(len({item[1] for item in observed}), 3)
            self.assertTrue(store.wait_recovered(5.0))
            self.assertFalse(store.degraded)
            events = store.fault_events()
            self.assertEqual(len(events), 3)
            self.assertTrue(all(event.state == "recovered" for event in events))
            for write_id in ("f1", "f2", "f3"):
                self.assertFalse(store.contains(write_id))
        finally:
            store.close()

    def test_queued_fault_events_each_get_repaired(self):
        store = PersistentStore(fresh_dir("fv-queue-")).open()
        monitor = store._monitor
        try:
            monitor.pause_recovery()
            first = monitor.on_flush_failure("q1", "synthetic one")
            second = monitor.on_flush_failure("q2", "synthetic two")
            self.assertNotEqual(first.event_id, second.event_id)
            self.assertTrue(store.degraded)
            self.assertEqual(monitor.active_event().event_id, first.event_id)

            monitor.resume_recovery()
            self.assertTrue(monitor.wait_recovered(5.0))
            self.assertFalse(store.degraded)
            events = {event.target_write_id: event for event in store.fault_events()}
            self.assertEqual(set(events), {"q1", "q2"})
            self.assertTrue(all(event.state == "recovered" for event in events.values()))

            store.commit("post-queue", b"visible")
            self.assertEqual(store.read("post-queue"), b"visible")
        finally:
            store.close()


class CrashRepairTest(unittest.TestCase):
    def test_torn_tail_and_open_event_are_repaired_on_restart(self):
        directory = fresh_dir("fv-crash-")
        store = PersistentStore(directory).open()
        try:
            store.commit("before", b"1")
            store.pause_recovery()
            store.inject_fault("lost")
            with self.assertRaises(CommitFailed):
                store.commit("lost", b"2")
            self.assertTrue(store.degraded)
            size_during_fault = os.path.getsize(os.path.join(directory, "journal.wal"))
        finally:
            # Hard close without recovery: torn tail and open event persist.
            store.close()

        reopened = PersistentStore(directory).open()
        try:
            self.assertEqual(reopened.read("before"), b"1")
            self.assertFalse(reopened.contains("lost"))
            self.assertFalse(reopened.degraded)
            self.assertTrue(
                all(event.state == "recovered" for event in reopened.fault_events())
            )
            size_after = os.path.getsize(os.path.join(directory, "journal.wal"))
            self.assertLess(size_after, size_during_fault)
            reopened.commit("after", b"3")
            self.assertEqual(reopened.read("after"), b"3")
        finally:
            reopened.close()

        again = PersistentStore(directory).open()
        try:
            self.assertEqual(again.read("before"), b"1")
            self.assertEqual(again.read("after"), b"3")
            self.assertFalse(again.contains("lost"))
        finally:
            again.close()

    def test_corrupted_frame_is_truncated_not_replayed(self):
        directory = fresh_dir("fv-corrupt-")
        store = PersistentStore(directory).open()
        try:
            store.commit("stable", b"ok")
        finally:
            store.close()
        path = os.path.join(directory, "journal.wal")
        with open(path, "ab") as handle:
            handle.write(b"FVB1" + struct.pack(">IBI", 999, 1, 0) + b"partial")

        reopened = PersistentStore(directory).open()
        try:
            self.assertEqual(reopened.read("stable"), b"ok")
            reopened.commit("post-repair", b"fine")
            self.assertEqual(reopened.read("post-repair"), b"fine")
        finally:
            reopened.close()


class ClosedStoreTest(unittest.TestCase):
    def test_operations_after_close_raise(self):
        from failvis import StoreClosedError

        store = PersistentStore(fresh_dir("fv-closed-")).open()
        store.commit("x", b"y")
        store.close()
        with self.assertRaises(StoreClosedError):
            store.commit("z", b"z")
        with self.assertRaises(StoreClosedError):
            store.read("x")


if __name__ == "__main__":
    unittest.main()
