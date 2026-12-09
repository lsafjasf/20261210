"""Integration edge cases: stale-lock takeover and recovery idempotency."""

from __future__ import annotations

import os

from genclean.manager import CleanupBudget, CleanupManager
from genclean.state import (
    PHASE_CLEANUP_PAUSED,
    PHASE_COMPLETED,
    PHASE_IDLE,
    PHASE_NEW_ACTIVE,
    PHASE_ROLLED_BACK,
    LockBusy,
)

from .helpers import ManagedRootTestCase


class StaleLockTests(ManagedRootTestCase):
    def test_live_lock_blocks_second_worker(self) -> None:
        with self.handoff("lock-run"):
            competitor = self.manager()
            with self.assertRaises(LockBusy):
                competitor.acquire()

    def test_recover_is_idempotent_when_settled(self) -> None:
        with self.handoff("idem-run") as manager:
            first = manager.recover()
            self.assertEqual(first["phase"], PHASE_NEW_ACTIVE)
            second = manager.recover()
            self.assertEqual(second["action"], "consistent_new_active")
            self.assertEqual(manager.store.phase, PHASE_NEW_ACTIVE)

    def test_paused_run_resumes_to_completion_and_rolls_back(self) -> None:
        with self.handoff("resume-run") as manager:
            manager.run_cleanup_pass(
                CleanupBudget(max_seconds=300, max_entries=3)
            )
            self.assertEqual(manager.store.phase, PHASE_CLEANUP_PAUSED)
            result = manager.run_cleanup_pass(
                CleanupBudget(max_seconds=300, max_entries=10_000),
                resumed=True,
            )
            self.assertEqual(result["phase"], PHASE_COMPLETED)
            rollback = manager.rollback(reason="after-full-cleanup")
            self.assertEqual(rollback["phase"], PHASE_ROLLED_BACK)
            self.assert_old_generation_complete()
            self.assert_pointer_target("old")

    def test_recovery_does_not_corrupt_idle_state(self) -> None:
        manager = self.manager()
        manager.acquire()
        try:
            manager.publish_initial("old")
            result = manager.recover()
            self.assertEqual(result["action"], "consistent_noop")
            self.assertEqual(manager.store.phase, PHASE_IDLE)
            self.assert_pointer_target("old")
        finally:
            manager.release()
