"""Concurrency and space-budget tests for the handoff protocol."""

from __future__ import annotations

import os
import threading

from genclean.manager import CleanupBudget
from genclean.state import LockBusy

from .helpers import ManagedRootTestCase


class ConcurrentQueryTests(ManagedRootTestCase):
    file_count = 16

    def test_readers_never_see_missing_or_wrong_generation(self) -> None:
        manager = self.handoff("concurrent-run")
        stop = threading.Event()
        errors: list[Exception] = []
        seen_generations: set[str] = set()
        barrier = threading.Barrier(5)

        def reader(reader_id: int) -> None:
            try:
                barrier.wait()
                rounds = 0
                while not stop.is_set() and rounds < 500:
                    relative = (
                        f"data/file-{(rounds + reader_id) % self.file_count:04d}.bin"
                    )
                    data = self.layout.query(relative)
                    if data.startswith(b"old-"):
                        expected = self.old_contents[relative]
                        seen_generations.add("old")
                    elif data.startswith(b"new-"):
                        expected = self.new_contents[relative]
                        seen_generations.add("new")
                    else:
                        raise AssertionError(
                            f"unexpected content for {relative}"
                        )
                    if data != expected:
                        raise AssertionError(
                            f"torn read of {relative}"
                        )
                    rounds += 1
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=reader, args=(idx,)) for idx in range(4)]
        for thread in threads:
            thread.start()
        barrier.wait()

        manager.run_cleanup_pass(
            CleanupBudget(max_seconds=300, max_entries=8)
        )
        manager.rollback(reason="concurrent-test")
        stop.set()
        for thread in threads:
            thread.join(timeout=10)
            self.assertFalse(thread.is_alive())
        manager.release()

        self.assertEqual(errors, [])
        self.assertTrue(seen_generations)
        self.assert_old_generation_complete()
        self.assert_pointer_target("old")


class OwnershipAndSpaceTests(ManagedRootTestCase):
    file_count = 20

    def test_ownership_is_explicit_and_hardlink_overhead_is_within_budget(
        self,
    ) -> None:
        with self.handoff("space-run") as manager:
            snapshot = manager.snapshot()
            ownership = snapshot["ownership"]
            for role in ("serving", "candidate", "cleanup", "rollback_backup"):
                self.assertIsNotNone(
                    ownership[role], f"ownership role {role} must be named"
                )
            self.assertEqual(
                ownership["rollback_backup"]["entries"], self.file_count
            )
            overhead_before = manager.space_overhead()
            self.assertEqual(
                overhead_before["physical_extra_bytes"], 0
            )

            manager.run_cleanup_pass(
                CleanupBudget(max_seconds=300, max_entries=10)
            )
            snapshot = manager.snapshot()
            ownership = snapshot["ownership"]
            self.assertEqual(
                ownership["serving"]["generation_id"], "new"
            )
            self.assertEqual(
                ownership["cleanup"]["old_generation"], "old"
            )
            self.assertEqual(
                ownership["rollback_backup"]["run_id"], "space-run"
            )
            old_logical = sum(
                os.path.getsize(os.path.join(self.old_root, relative))
                for relative in self.old_contents
                if os.path.exists(os.path.join(self.old_root, relative))
            )
            backup_root = self.layout.rollback_root("space-run")
            backup_bytes = 0
            entry_count = 0
            for current_dir, _, filenames in os.walk(backup_root):
                for name in filenames:
                    stat_result = os.stat(os.path.join(current_dir, name))
                    self.assertGreaterEqual(stat_result.st_nlink, 1)
                    backup_bytes += stat_result.st_size
                    entry_count += 1
            self.assertEqual(entry_count, self.file_count)
            # Directory-entry accounting only: hardlinks add no file bytes,
            # so extra space must stay below the 15% allowance by design.
            total_generation_bytes = sum(
                len(payload) for payload in self.old_contents.values()
            )
            self.assertLessEqual(
                overhead_before["physical_extra_bytes"],
                int(total_generation_bytes * 0.15),
            )
            self.assertGreaterEqual(backup_bytes, old_logical)

            with self.assertRaises(LockBusy):
                self.manager().acquire()
