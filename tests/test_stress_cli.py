"""Regression test for the standalone acceptance command."""

from __future__ import annotations

import subprocess
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "stress_check.py"


class TestStressCLI(unittest.TestCase):
    def test_stress_check_passes_all_gates_without_writing(self) -> None:
        completed = subprocess.run(
            [
                sys.executable,
                str(SCRIPT),
                "--no-write",
                "--extra-seeds",
                "7",
            ],
            cwd=ROOT,
            text=True,
            capture_output=True,
            timeout=45.0,
            check=False,
        )
        self.assertEqual(
            completed.returncode,
            0,
            msg=f"stdout:\n{completed.stdout}\nstderr:\n{completed.stderr}",
        )
        self.assertIn("ALL ACCEPTANCE GATES PASSED", completed.stdout)


if __name__ == "__main__":
    unittest.main()
