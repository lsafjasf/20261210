from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from dpisol import Archive, IsolationPlanner, RecoveryConfig, RecoveryRunner
from dpisol.errors import RecoveryCancelled
from dpisol.fixture import FixtureConfig, build_synthetic_fixture

ROOT = Path(__file__).resolve().parents[1]
TMP_ROOT = ROOT / ".test-tmp"


def make_config() -> FixtureConfig:
    return FixtureConfig(
        seed=20261210,
        dict_shards=3,
        entries_per_shard=8,
        entry_size=256,
        literal_size=32,
        refs_per_shard=4,
        tokens_per_page=6,
        data_pages=3,
        data_page_size=4096,
        corrupt_dict_shards=(0, 1),
        corrupt_reference_tokens=((2, 0),),
        corrupt_data_payload=(0,),
        corrupt_header_data=(1,),
    )


class DPIsolContractTests(unittest.TestCase):
    def setUp(self) -> None:
        TMP_ROOT.mkdir(parents=True, exist_ok=True)
        self.tmp = Path(tempfile.mkdtemp(prefix="dpisol-test-", dir=TMP_ROOT))
        self.archive_path = self.tmp / "multi-corrupt.dpiso"
        self.build = build_synthetic_fixture(self.archive_path, make_config())
        self.manifest = self.build.manifest

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_planner_isolates_roots_and_dependency_closure(self) -> None:
        with Archive(self.archive_path, chunk_size=4096) as archive:
            plan = IsolationPlanner(archive).plan()

        healthy_ids = [page.page_id for page in plan.eligible]
        failed_ids = sorted(
            page_id for page_id, report in plan.reports.items() if not report.healthy
        )
        self.assertEqual(healthy_ids, self.manifest["expected_healthy_ids"])
        self.assertEqual(failed_ids, self.manifest["expected_failed_ids"])
        self.assertEqual(plan.root_corrupt_ids, [100, 101, 12000, 20000, 20001])
        self.assertEqual(
            plan.dependency_affected_ids,
            [10000, 10001, 10002, 10003, 11000, 11001, 11002, 11003],
        )

        self.assertEqual(plan.reports[100].status, "failed_own_corruption")
        self.assertFalse(plan.reports[100].payload_crc_ok)
        self.assertEqual(plan.reports[20001].status, "failed_header_corruption")
        self.assertFalse(plan.reports[20001].header_valid)
        self.assertIsNone(plan.reports[20001].payload_crc_ok)
        blocked = plan.reports[10000]
        self.assertEqual(blocked.status, "failed_dependency_isolation")
        self.assertEqual(blocked.blocked_by, 100)
        self.assertEqual(blocked.root_corruption_ids, [100])
        self.assertEqual(blocked.dependencies, [100])

    def test_full_recovery_verifies_every_healthy_logical_page(self) -> None:
        output = self.tmp / "recovered"
        with Archive(self.archive_path, chunk_size=4096) as archive:
            plan = IsolationPlanner(archive).plan()
            runner = RecoveryRunner(
                archive, plan, RecoveryConfig(output_dir=output, chunk_size=4096)
            )
            result = runner.run()

        self.assertEqual(result.report["written_count"], len(self.manifest["expected_healthy_ids"]))
        self.assertEqual(result.decode_failures, [])
        for metadata in self.manifest["pages"]:
            page_id = metadata["page_id"]
            if page_id not in self.manifest["expected_healthy_ids"]:
                self.assertFalse((output / "pages" / f"{page_id}.bin").exists())
                continue
            path = output / "pages" / f"{page_id}.bin"
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
            self.assertEqual(digest, metadata["logical_sha256"])
            entry = next(item for item in result.entries if item["page_id"] == page_id)
            self.assertEqual(entry["sha256"], digest)

        quarantine = json.loads((output / "quarantine.json").read_text())
        self.assertEqual(len(quarantine["quarantined_pages"]), 5)
        self.assertEqual(len(quarantine["dependency_affected_pages"]), 8)
        self.assertEqual(quarantine["decode_failures"], [])
        self.assertTrue((output / "recovery-complete.json").exists())

    def test_cli_failed_pages_have_zero_stdout_and_healthy_read_matches(self) -> None:
        env = os.environ.copy()
        env["PYTHONPATH"] = str(ROOT)
        for page_id in self.manifest["expected_failed_ids"]:
            proc = subprocess.run(
                [sys.executable, "-m", "dpisol", "read", str(self.archive_path), str(page_id)],
                cwd=ROOT,
                env=env,
                capture_output=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 2, page_id)
            self.assertEqual(proc.stdout, b"", page_id)
            self.assertIn(f"page {page_id} is unsafe".encode(), proc.stderr)

        healthy_dict = self.manifest["pages"][2]
        self.assertEqual(healthy_dict["page_id"], 102)
        proc = subprocess.run(
            [sys.executable, "-m", "dpisol", "read", str(self.archive_path), "102"],
            cwd=ROOT,
            env=env,
            capture_output=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr.decode())
        self.assertEqual(hashlib.sha256(proc.stdout).hexdigest(), healthy_dict["logical_sha256"])
