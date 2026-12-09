"""Lifecycle tests: handoff contract, full/partial cleanup and rollback."""

from __future__ import annotations

import os

from genclean.manager import CleanupBudget, RollbackError
from genclean.manifest import ManifestError, validate_generation_id
from genclean.state import (
    PHASE_COMPLETED,
    PHASE_NEW_ACTIVE,
    PHASE_ROLLED_BACK,
)

from .helpers import ManagedRootTestCase


class HandoffRollbackTests(ManagedRootTestCase):
    def test_handoff_publishes_complete_new_generation(self) -> None:
        with self.handoff() as manager:
            snapshot = manager.snapshot()
            self.assertEqual(snapshot["phase"], PHASE_NEW_ACTIVE)
            self.assertEqual(snapshot["active_generation"], "new")
            ownership = snapshot["ownership"]
            self.assertEqual(ownership["serving"]["generation_id"], "new")
            self.assertEqual(
                ownership["cleanup"]["old_generation"], "old"
            )
            self.assertTrue(ownership["rollback_backup"]["protected"])
            self.assertTrue(ownership["rollback_backup"]["hardlink"])
            for relative, payload in self.new_contents.items():
                self.assertEqual(
                    self.layout.query(relative), payload
                )

    def test_full_cleanup_then_rollback_restores_every_deleted_file(self) -> None:
        with self.handoff() as manager:
            result = manager.run_cleanup_pass(
                CleanupBudget(max_seconds=300, max_entries=10_000)
            )
            self.assertEqual(result["phase"], PHASE_COMPLETED)
            self.assertEqual(result["remaining"], 0)
            for relative in self.old_contents:
                self.assertFalse(
                    os.path.exists(os.path.join(self.old_root, relative))
                )

            rollback_result = manager.rollback(reason="manual")
            self.assertEqual(rollback_result["phase"], PHASE_ROLLED_BACK)
            self.assertEqual(
                rollback_result["restored"], self.file_count
            )
            self.assert_old_generation_complete()
            self.assert_pointer_target("old")
            for relative in self.old_contents:
                self.assertEqual(
                    self.layout.query(relative),
                    self.old_contents[relative],
                )

    def test_partial_cleanup_rolls_back_without_dangling_reference(self) -> None:
        with self.handoff() as manager:
            result = manager.run_cleanup_pass(
                CleanupBudget(max_seconds=300, max_entries=5)
            )
            self.assertEqual(result["total_deleted"], 5)
            self.assertEqual(result["remaining"], 7)
            rollback_result = manager.rollback(reason="manual")
            self.assertEqual(rollback_result["restored"], 5)
            self.assert_old_generation_complete()
            self.assert_pointer_target("old")

            manifest = manager.load_manifest()
            for entry in manifest.old_entries():
                absolute = os.path.join(self.old_root, entry.path)
                self.assertTrue(
                    os.path.isfile(absolute),
                    f"dangling reference risk at {entry.path}",
                )

    def test_rollback_before_commit_is_rejected(self) -> None:
        manager = self.manager()
        manager.acquire()
        try:
            manager.publish_initial("old")
            manager.prepare_handoff("old", "new", "pre-commit")
            with self.assertRaises(RollbackError):
                manager.rollback()
        finally:
            manager.release()


class PathAndManifestTests(ManagedRootTestCase):
    def test_generation_ids_are_restricted(self) -> None:
        for bad in ("", "a/b", "..", "../escape", "x" * 64, "/abs", "."):
            with self.assertRaises(ManifestError):
                validate_generation_id(bad)
        for good in ("old", "new", "g-2026", "gen_1.2"):
            self.assertEqual(validate_generation_id(good), good)

    def test_relative_path_rejects_escape(self) -> None:
        from genclean.manifest import safe_relative_path

        for bad in ("../escape", "a/../../b", "/abs/path", "a//b", ""):
            with self.assertRaises(ManifestError):
                safe_relative_path(bad)
        self.assertEqual(safe_relative_path("a/./b/c"), "a/b/c")
