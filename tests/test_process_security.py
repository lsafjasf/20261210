from __future__ import annotations

import subprocess
import sys
import unittest

from sharedstate.contract import SEMANTIC_VERSION
from sharedstate.store import SharedStateStore
from tests.helpers import cleanup, test_dir


class ProcessSecurityTests(unittest.TestCase):
    def setUp(self) -> None:
        self.root = test_dir("process-")
        self.db_path = self.root / "state.db"
        self.store = SharedStateStore(self.db_path)
        self.store.initialize(reset=True)
        self.store.register_generation(
            2, label="new", semantic_version=SEMANTIC_VERSION
        )

    def tearDown(self) -> None:
        cleanup(self.root)

    def _once(self, epoch: int, semver: str, key: str) -> subprocess.CompletedProcess[bytes]:
        return subprocess.run(
            [
                sys.executable,
                "-m",
                "sharedstate.worker",
                "--db",
                str(self.db_path),
                "--epoch",
                str(epoch),
                "--semver",
                semver,
                "--once",
                "--once-key",
                key,
                "--events",
                str(self.root / "events.jsonl"),
            ],
            cwd=".",
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            timeout=5.0,
            check=False,
        )

    def test_worker_exit_codes_distinguish_epoch_and_semantics(self) -> None:
        stale = self._once(2, SEMANTIC_VERSION, "process:stale")
        self.assertEqual(stale.returncode, 2)
        semantic = self._once(1, "9.9.9", "process:semantic")
        self.assertEqual(semantic.returncode, 3)
        self.assertIsNone(self.store.read("process:stale"))
        self.assertIsNone(self.store.read("process:semantic"))

    def test_active_worker_commits_and_finishes_cleanly(self) -> None:
        events_path = self.root / "active.events.jsonl"
        completed = subprocess.run(
            [
                sys.executable,
                "-m",
                "sharedstate.worker",
                "--db",
                str(self.db_path),
                "--epoch",
                "1",
                "--events",
                str(events_path),
                "--duration",
                "0.25",
                "--stats-interval",
                "0.05",
            ],
            cwd=".",
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            timeout=5.0,
            check=False,
        )
        self.assertEqual(completed.returncode, 0)
        self.assertGreater(self.store.count_ledger(), 0)
        self.assertIn('"type":"final"', events_path.read_text(encoding="utf-8"))
