"""Auto-recovery campaigns: count faults and timed fault windows."""

import time
import unittest

from failvis import CommitFailed

from .support import fresh_dir, open_store, payload, verify_restart


class CountFaultRecoveryTest(unittest.TestCase):
    def test_count_faults_self_heal_and_attribute(self):
        directory = fresh_dir("fv-count-")
        store = open_store(directory)
        targets = [f"count-target-{i}" for i in range(5)]
        store.inject_count_faults(targets)

        client_failures = 0
        attempts = 30
        confirmed: dict[str, bytes] = {}
        failure_ids: set[str] = set()
        try:
            for index in range(attempts):
                write_id = f"count-write-{index:03d}"
                if index < len(targets):
                    write_id = targets[index]
                try:
                    store.commit(write_id, payload(write_id))
                    confirmed[write_id] = payload(write_id)
                except CommitFailed as exc:
                    client_failures += 1
                    failure_ids.add(exc.write_id)
                    event = store.fault_events()[-1]
                    self.assertEqual(exc.event_id, event.event_id)
                    self.assertEqual(event.target_write_id, exc.write_id)
                    self.assertTrue(store.wait_healthy(5.0))

            self.assertTrue(store.wait_healthy(5.0))
            self.assertEqual(client_failures, len(targets))
            self.assertEqual(failure_ids, set(targets))
            self.assertEqual(len(confirmed), attempts - len(targets))
            self.assertFalse(store.degraded)
            for target in targets:
                self.assertFalse(store.contains(target))

            max_internal = max(
                event.recovery_ms or 0.0 for event in store.fault_events()
            )
            self.assertLess(max_internal, 5000.0)

            mismatches, extras = verify_restart(directory, confirmed)
            self.assertEqual(mismatches, [])
            self.assertEqual(extras, [])
        finally:
            store.close()


class TimedFaultRecoveryTest(unittest.TestCase):
    def test_timed_window_recovers_within_five_seconds(self):
        directory = fresh_dir("fv-timed-")
        store = open_store(directory)
        window_s = 0.4
        store.start_timed_fault_window(window_s, failure_rate=0.4)

        failures = 0
        confirmed: dict[str, bytes] = {}
        index = 0
        start = time.monotonic()
        try:
            while time.monotonic() - start < window_s + 0.05 or store.degraded:
                write_id = f"timed-write-{index:04d}"
                try:
                    store.commit(write_id, payload(write_id))
                    confirmed[write_id] = payload(write_id)
                except CommitFailed as exc:
                    failures += 1
                    event = store.fault_events()[-1]
                    self.assertEqual(exc.event_id, event.event_id)
                    self.assertEqual(event.target_write_id, write_id)
                    self.assertTrue(store.wait_healthy(5.0))
                index += 1
                if index > 2000:
                    break

            self.assertTrue(store.wait_recovered(5.0))
            self.assertFalse(store.degraded)
            self.assertGreater(failures, 0)
            self.assertGreaterEqual(len(confirmed), failures)

            events = store.fault_events()
            self.assertEqual(len(events), failures)
            span = max(event.recovery_ms or 0.0 for event in events)
            self.assertLess(span, 5000.0)

            for write_id, data in confirmed.items():
                self.assertEqual(store.read(write_id), data)

            mismatches, extras = verify_restart(directory, confirmed)
            self.assertEqual(mismatches, [])
            self.assertEqual(extras, [])
        finally:
            store.close()


if __name__ == "__main__":
    unittest.main()
