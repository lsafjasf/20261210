"""Sequential campaign: 100 directed flush failures, zero false successes."""

import unittest


from failvis import CommitFailed

from .support import (
    expect_commit_failed,
    expect_rejected,
    fresh_dir,
    open_store,
    payload,
    verify_restart,
)

TRIALS = 100


class SequentialCampaignTest(unittest.TestCase):
    def setUp(self):
        self.directory = fresh_dir("fv-seq-")
        self.store = open_store(self.directory)
        self.expected: dict[str, bytes] = {}
        self.episodes = []
        self.false_successes = 0
        self.attribution_errors = 0
        self.degraded_rejections = 0
        self.recovery_wall_ms = []

    def tearDown(self):
        self.store.close()

    def test_one_hundred_directed_failures(self):
        store = self.store
        for trial in range(TRIALS):
            target = f"target-{trial:03d}"
            store.inject_fault(target)

            # Hold recovery open long enough to observe the degraded window
            # deterministically; repair still completes in well under 5s.
            store.pause_recovery()
            exc, client_ms = expect_commit_failed(store, target)
            self.assertIsInstance(exc, CommitFailed)
            self.assertEqual(exc.write_id, target)
            if exc.write_id != target:
                self.false_successes += 1

            active = store.active_fault_event()
            self.assertIsNotNone(active)
            event = store.fault_events()[-1]
            self.assertEqual(event.target_write_id, target)
            self.assertEqual(exc.event_id, event.event_id)
            if exc.event_id != event.event_id or event.target_write_id != target:
                self.attribution_errors += 1

            rejected = expect_rejected(store, f"{target}-probe")
            if rejected.event_id == event.event_id:
                self.degraded_rejections += 1
            self.assertTrue(store.degraded)
            self.assertFalse(store.contains(target))

            store.resume_recovery()
            self.assertTrue(store.wait_recovered(5.0))
            internal_ms = event.recovery_ms
            self.recovery_wall_ms.append(internal_ms)
            self.assertLessEqual(internal_ms, 5000.0)
            self.assertFalse(store.degraded)

            follow_up = f"target-{trial:03d}-ok"
            store.commit(follow_up, payload(follow_up))
            self.expected[follow_up] = payload(follow_up)
            self.assertFalse(store.contains(target))

            self.episodes.append(
                {
                    "trial": trial,
                    "target": target,
                    "error_type": type(exc).__name__,
                    "error_write_id": exc.write_id,
                    "event_id": exc.event_id,
                    "fault_event_id": event.event_id,
                    "client_ms": client_ms,
                    "recovery_internal_ms": internal_ms,
                    "degraded_rejected": rejected.event_id == event.event_id,
                }
            )

        self.assertEqual(self.false_successes, 0)
        self.assertEqual(self.attribution_errors, 0)
        self.assertEqual(self.degraded_rejections, TRIALS)
        self.assertEqual(len(self.episodes), TRIALS)
        self.assertLess(max(self.recovery_wall_ms), 5000.0)

        # Confirmed writes must be visible while the process is alive...
        for write_id, data in self.expected.items():
            self.assertEqual(self.store.read(write_id), data)

        # ...and after a full restart, with no failed target leaking through.
        mismatches, extras = verify_restart(self.directory, self.expected)
        self.assertEqual(mismatches, [])
        self.assertEqual(extras, [])

        reopened = open_store(self.directory)
        try:
            for trial in range(TRIALS):
                self.assertFalse(reopened.contains(f"target-{trial:03d}"))
            self.assertEqual(len(reopened.fault_events()), TRIALS)
            self.assertTrue(
                all(event.state == "recovered" for event in reopened.fault_events())
            )
        finally:
            reopened.close()


if __name__ == "__main__":
    unittest.main()
