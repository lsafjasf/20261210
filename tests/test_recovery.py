"""Recovery tests: restart safety, cutover completion and rollback resume."""

from __future__ import annotations

import os

from genclean.events import read_events
from genclean.manager import CleanupBudget, CleanupManager
from genclean.state import (
    PHASE_CLEANUP_PAUSED,
    PHASE_NEW_ACTIVE,
    PHASE_ROLLED_BACK,
    PHASE_ROLLING_BACK,
    StateStore,
)

from .helpers import ManagedRootTestCase


class RecoveryTests(ManagedRootTestCase):
    def _fresh_manager(self) -> CleanupManager:
        """Simulate a restart: reopen state without reusing in-memory data."""

        manager = CleanupManager(self.root)
        manager.acquire(break_stale=True)
        return manager

    def test_recover_finishes_cutover_after_pointer_was_published(self) -> None:
        with self.handoff("cutover-run") as manager:
            self.assert_pointer_target("new")
            self.assertEqual(manager.snapshot()["phase"], PHASE_NEW_ACTIVE)

        crashed = StateStore.open(self.root)
        crashed.commit(phase="staged")

        with self._fresh_manager() as restarted:
            result = restarted.recover()
            self.assertEqual(result["action"], "finished_cutover")
            self.assertEqual(restarted.store.phase, PHASE_NEW_ACTIVE)
            self.assert_pointer_target("new")
            for relative, payload in self.new_contents.items():
                self.assertEqual(self.layout.query(relative), payload)

    def test_recover_resumes_rollback_from_rolling_back_state(self) -> None:
        with self.handoff("rollback-resume") as manager:
            manager.run_cleanup_pass(
                CleanupBudget(max_seconds=300, max_entries=6)
            )
            manager.store.commit(
                phase=PHASE_ROLLING_BACK,
                rollback_started_ns=1,
                rollback_reason="crash",
            )

        with self._fresh_manager() as restarted:
            result = restarted.recover()
            self.assertEqual(result["action"], "resumed_rollback")
            self.assertEqual(restarted.store.phase, PHASE_ROLLED_BACK)
            self.assert_old_generation_complete()
            self.assert_pointer_target("old")
            events = read_events(
                self.layout.events_path("rollback-resume")
            )
            names = [event["event"] for event in events]
            self.assertIn("rollback_committed", names)

    def test_restart_pauses_cleanup_and_new_manager_can_rollback(self) -> None:
        with self.handoff("restart-run") as manager:
            manager.run_cleanup_pass(
                CleanupBudget(max_seconds=300, max_entries=4)
            )
            manager.store.commit(phase="cleanup_running")

        with self._fresh_manager() as restarted:
            result = restarted.recover()
            self.assertEqual(
                result["action"], "paused_inflight_cleanup"
            )
            self.assertEqual(restarted.store.phase, PHASE_CLEANUP_PAUSED)
            rollback = restarted.rollback(reason="post-restart")
            self.assertEqual(rollback["restored"], 4)
            self.assert_old_generation_complete()
            self.assert_pointer_target("old")

            snapshot = restarted.snapshot()
            self.assertEqual(
                snapshot["ownership"]["serving"]["generation_id"], "old"
            )
            self.assertTrue(
                snapshot["ownership"]["serving"]["restored"]
            )
