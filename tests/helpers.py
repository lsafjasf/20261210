"""Shared helpers for genclean test cases."""

from __future__ import annotations

import os
import tempfile
import unittest

from genclean.layout import Layout
from genclean.manager import CleanupManager


class ManagedRootTestCase(unittest.TestCase):
    """Base case that builds a managed root with old/new generation trees."""

    file_count: int = 12

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="genclean-test-")
        self.root = self._tmp.name
        self.layout = Layout(self.root)
        os.makedirs(self.layout.generations_dir, exist_ok=True)
        self.old_root = self.layout.generation_root("old")
        self.new_root = self.layout.generation_root("new")
        os.makedirs(os.path.join(self.old_root, "data"))
        os.makedirs(os.path.join(self.new_root, "data"))
        self.old_contents: dict[str, bytes] = {}
        self.new_contents: dict[str, bytes] = {}
        for index in range(self.file_count):
            relative = f"data/file-{index:04d}.bin"
            old_payload = (f"old-{index}|" * 32).encode("utf-8")
            new_payload = (f"new-{index}|" * 48).encode("utf-8")
            with open(os.path.join(self.old_root, relative), "wb") as handle:
                handle.write(old_payload)
            with open(os.path.join(self.new_root, relative), "wb") as handle:
                handle.write(new_payload)
            self.old_contents[relative] = old_payload
            self.new_contents[relative] = new_payload

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def manager(self) -> CleanupManager:
        return CleanupManager(self.root)

    def handoff(self, run_id: str = "run-1") -> CleanupManager:
        manager = self.manager()
        manager.acquire()
        manager.publish_initial("old")
        manager.prepare_handoff("old", "new", run_id)
        manager.commit_handoff(run_id)
        return manager

    def assert_old_generation_complete(self) -> None:
        for relative, payload in self.old_contents.items():
            absolute = os.path.join(self.old_root, relative)
            self.assertTrue(
                os.path.isfile(absolute), f"missing restored file {relative}"
            )
            with open(absolute, "rb") as handle:
                self.assertEqual(handle.read(), payload)

    def assert_pointer_target(self, generation_id: str) -> None:
        self.assertEqual(
            self.layout.active_generation_id(), generation_id
        )
