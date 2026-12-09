from __future__ import annotations

import unittest

from sharedstate.supervisor import run_acceptance
from tests.helpers import cleanup, test_dir


class AcceptanceTests(unittest.TestCase):
    def test_short_acceptance_scenario_passes_every_gate(self) -> None:
        root = test_dir("acceptance-")
        try:
            report = run_acceptance(
                root,
                baseline_seconds=0.25,
                migration_seconds=0.35,
            )
        finally:
            cleanup(root)
        self.assertEqual(report["status"], "PASS", report["failures"])
        self.assertTrue(all(report["checks"].values()))
        self.assertLessEqual(report["metrics"]["max_handoff_ms"], 10000)
        self.assertLessEqual(report["metrics"]["rollback_ms"], 2000)
        self.assertGreaterEqual(report["metrics"]["throughput_ratio"], 0.80)
