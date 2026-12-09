from __future__ import annotations

import json
import shutil
import tempfile
import threading
import unittest
from pathlib import Path

from dpisol import Archive, IsolationPlanner, RecoveryConfig, RecoveryRunner
from dpisol.errors import RecoveryCancelled
from dpisol.fixture import FixtureConfig, build_synthetic_fixture

ROOT = Path(__file__).resolve().parents[1]
TMP_ROOT = ROOT / ".test-tmp"


class CancellationResumeTests(unittest.TestCase):
    def setUp(self) -> None:
        TMP_ROOT.mkdir(parents=True, exist_ok=True)
        self.tmp = Path(tempfile.mkdtemp(prefix="dpisol-cancel-", dir=TMP_ROOT))
        self.archive_path = self.tmp / "cancel.dpiso"
        self.build = build_synthetic_fixture(
            self.archive_path,
            FixtureConfig(
                seed=4242,
                dict_shards=2,
                entries_per_shard=10,
                entry_size=512,
                literal_size=64,
                refs_per_shard=3,
                tokens_per_page=8,
                data_pages=2,
                data_page_size=1024,
                corrupt_dict_shards=(0,),
                corrupt_reference_tokens=((1, 1),),
                corrupt_data_payload=(0,),
                corrupt_header_data=(0,),
            ),
        )
        self.output = self.tmp / "recovery"

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _plan(self, archive: Archive):
        return IsolationPlanner(archive).plan()

    def test_cancel_after_checkpoint_then_resume_is_complete_and_idempotent(self) -> None:
        with Archive(self.archive_path, chunk_size=2048) as archive:
            plan = self._plan(archive)
            self.assertGreaterEqual(len(plan.eligible), 4)
            runner = RecoveryRunner(
                archive,
                plan,
                RecoveryConfig(output_dir=self.output, cancel_after=2, chunk_size=2048),
            )
            with self.assertRaises(RecoveryCancelled):
                runner.run()

            checkpoint = json.loads((self.output / "recovery-checkpoint.json").read_text())
            self.assertEqual(len(checkpoint["completed"]), 2)
            self.assertEqual(len(list((self.output / "pages").glob("*.bin"))), 2)
            report = json.loads((self.output / "recovery-report.json").read_text())
            self.assertTrue(report["cancelled"])

            resume = RecoveryRunner(
                archive,
                plan,
                RecoveryConfig(output_dir=self.output, chunk_size=2048),
            )
            result = resume.run()
            self.assertEqual(result.report["written_count"], len(plan.eligible))
            self.assertEqual(result.report["resumed_count"], 2)
            self.assertEqual(result.report["recovered_this_run"], len(plan.eligible) - 2)
            self.assertEqual(result.decode_failures, [])

            again = RecoveryRunner(
                archive,
                plan,
                RecoveryConfig(output_dir=self.output, chunk_size=2048),
            )
            idempotent = again.run()
            self.assertEqual(idempotent.report["resumed_count"], len(plan.eligible))
            self.assertEqual(idempotent.report["recovered_this_run"], 0)

        manifest = json.loads((self.output / "manifest.json").read_text())
        self.assertEqual(len(manifest["pages"]), len(plan.eligible))
        for entry in manifest["pages"]:
            actual = (self.output / entry["file"]).read_bytes()
            import hashlib

            self.assertEqual(hashlib.sha256(actual).hexdigest(), entry["sha256"])

    def test_pre_set_cancel_event_stops_before_pages(self) -> None:
        event = threading.Event()
        event.set()
        with Archive(self.archive_path) as archive:
            plan = self._plan(archive)
            runner = RecoveryRunner(
                archive,
                plan,
                RecoveryConfig(output_dir=self.output, cancel_event=event),
            )
            with self.assertRaises(RecoveryCancelled):
                runner.run()
        self.assertFalse((self.output / "recovery-checkpoint.json").exists())


if __name__ == "__main__":
    unittest.main()
