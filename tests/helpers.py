from __future__ import annotations

import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from compaction import Store


class StoreTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.store = Store(self.root, create=True)

    def tearDown(self) -> None:
        self.temp.cleanup()

    @staticmethod
    def workload() -> tuple[list[tuple[str, str | None]], dict[str, str]]:
        changes: list[tuple[str, str | None]] = []
        expected: dict[str, str] = {}
        for index in range(900):
            key = f"user:{index % 211:03d}"
            if index % 19 == 0:
                changes.append((key, None))
                expected.pop(key, None)
            else:
                value = f"v{index}:" + ("payload-" * 43)
                changes.append((key, value))
                expected[key] = value
        return changes, expected

    def populate(self) -> dict[str, str]:
        changes, expected = self.workload()
        for offset in range(0, len(changes), 37):
            self.store.write_batch(changes[offset : offset + 37])
        return expected

    def run_cli(self, *args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, "-m", "compaction", *args],
            cwd=Path(__file__).resolve().parents[1],
            capture_output=True,
            text=True,
            env={**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[1])},
            timeout=60,
        )
