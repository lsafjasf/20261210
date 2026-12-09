"""Concurrent campaign: 100 rounds of 12 workers with one directed fault each."""

import random
import threading
import unittest

from failvis import CommitFailed, WriteRejected

from .support import fresh_dir, open_store, payload, verify_restart

ROUNDS = 100
WORKERS = 12


class ConcurrentCampaignTest(unittest.TestCase):
    def test_concurrent_directed_failures(self):
        directory = fresh_dir("fv-conc-")
        store = open_store(directory)
        rng = random.Random(20261210)

        false_successes = 0
        attribution_errors = 0
        batch_errors = 0
        rejected_writes = 0
        max_recovery_ms = 0.0
        confirmed: dict[str, bytes] = {}
        rounds_report = []
        confirmed_lock = threading.Lock()

        try:
            for round_index in range(ROUNDS):
                prefix = f"c{round_index:03d}"
                batch_ids = [f"{prefix}-k{i:02d}" for i in range(WORKERS)]
                rng.shuffle(batch_ids)
                target = rng.choice(batch_ids)
                store.inject_fault(target)

                outcomes: dict[str, str] = {}
                outcomes_lock = threading.Lock()
                barrier = threading.Barrier(WORKERS)

                def worker(write_id: str) -> None:
                    nonlocal false_successes, attribution_errors, rejected_writes
                    barrier.wait()
                    try:
                        store.commit(write_id, payload(write_id))
                        with outcomes_lock:
                            outcomes[write_id] = "committed"
                        with confirmed_lock:
                            confirmed[write_id] = payload(write_id)
                    except CommitFailed as exc:
                        with outcomes_lock:
                            outcomes[write_id] = "failed"
                        if exc.write_id != write_id:
                            attribution_errors += 1
                        event = next(
                            event
                            for event in store.fault_events()
                            if event.event_id == exc.event_id
                        )
                        if event.target_write_id != write_id:
                            attribution_errors += 1
                    except WriteRejected:
                        with outcomes_lock:
                            outcomes[write_id] = "rejected"
                        rejected_writes += 1

                threads = [
                    threading.Thread(target=worker, args=(write_id,))
                    for write_id in batch_ids
                ]
                for thread in threads:
                    thread.start()
                for thread in threads:
                    thread.join()

                self.assertTrue(store.wait_recovered(5.0))
                active = [
                    event
                    for event in store.fault_events()
                    if event.state == "open"
                ]
                self.assertEqual(active, [])

                target_outcome = outcomes.get(target)
                if target_outcome == "committed":
                    false_successes += 1
                self.assertNotEqual(target_outcome, "committed")
                self.assertFalse(store.contains(target))

                fault_events = [
                    event
                    for event in store.fault_events()
                    if event.target_write_id == target
                ]
                self.assertEqual(len(fault_events), 1)
                event = fault_events[0]
                max_recovery_ms = max(max_recovery_ms, event.recovery_ms or 0.0)

                committed_ids = [
                    write_id for write_id in batch_ids if outcomes.get(write_id) == "committed"
                ]
                rejected = sum(1 for state in outcomes.values() if state == "rejected")
                # Every non-target outcome must be deterministic: no write may
                # be both committed and rejected/failed.
                if len(outcomes) != WORKERS:
                    batch_errors += 1
                for write_id in committed_ids:
                    if not store.contains(write_id):
                        batch_errors += 1

                rounds_report.append(
                    {
                        "round": round_index,
                        "target": target,
                        "target_failed": target_outcome != "committed",
                        "target_error_id": target if target_outcome == "failed" else None,
                        "event_id": event.event_id,
                        "rejected": rejected,
                        "committed": len(committed_ids),
                        "recovery_ms": event.recovery_ms,
                    }
                )

            self.assertEqual(false_successes, 0)
            self.assertEqual(attribution_errors, 0)
            self.assertEqual(batch_errors, 0)
            self.assertLess(max_recovery_ms, 5000.0)
            self.assertEqual(len(rounds_report), ROUNDS)

            for write_id, data in confirmed.items():
                self.assertEqual(store.read(write_id), data)

            mismatches, extras = verify_restart(directory, confirmed)
            self.assertEqual(mismatches, [])
            self.assertEqual(extras, [])
        finally:
            store.close()


if __name__ == "__main__":
    unittest.main()
