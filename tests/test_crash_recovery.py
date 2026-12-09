from __future__ import annotations

import time
import tempfile
import unittest
from pathlib import Path

from compaction import CompactionConfig, Compactor, Store

from tests.helpers import StoreTest


FAULT_POINTS = (
    "part_temp_fsynced",
    "part_renamed",
    "part_checkpointed",
    "merge_completed",
    "version_meta_written",
    "version_renamed",
    "sealed_checkpointed",
    "before_manifest_replace",
    "manifest_replaced",
    "job_committed",
)


class CrashRecoveryTests(StoreTest):
    def test_every_durability_fence_recovers_without_duplicates(self) -> None:
        for phase in FAULT_POINTS:
            with self.subTest(phase=phase):
                self.temp.cleanup()
                self.temp = tempfile.TemporaryDirectory()
                self.root = Path(self.temp.name)
                self.store = Store(self.root, create=True)
                expected = self._populate_large()
                crash = self.run_cli(
                    "compact",
                    str(self.root),
                    "--part-bytes",
                    "65536",
                    "--crash-at",
                    phase,
                )
                self.assertEqual(crash.returncode, 197, crash.stderr)
                self._assert_complete_either_boundary(expected, phase)
                started = time.monotonic()
                resumed = self.run_cli(
                    "compact", str(self.root), "--part-bytes", "65536"
                )
                elapsed = time.monotonic() - started
                self.assertEqual(resumed.returncode, 0, resumed.stderr)
                self.assertLessEqual(elapsed, 600)
                self._assert_compacted_exactly(expected)

    def test_repeated_termination_resumes_at_part_boundaries(self) -> None:
        expected = self._populate_large()
        for _ in range(3):
            crash = self.run_cli(
                "compact",
                str(self.root),
                "--part-bytes",
                "65536",
                "--crash-at",
                "part_checkpointed",
            )
            self.assertEqual(crash.returncode, 197, crash.stderr)
            self._assert_complete_either_boundary(expected, "part_checkpointed")
        crash = self.run_cli(
            "compact",
            str(self.root),
            "--part-bytes",
            "65536",
            "--crash-at",
            "version_renamed",
        )
        self.assertEqual(crash.returncode, 197, crash.stderr)
        final = self.run_cli("compact", str(self.root), "--part-bytes", "65536")
        self.assertEqual(final.returncode, 0, final.stderr)
        self._assert_compacted_exactly(expected)

    def test_uncommitted_version_is_not_visible_after_crash(self) -> None:
        expected = self._populate_large()
        crash = self.run_cli(
            "compact",
            str(self.root),
            "--part-bytes",
            "65536",
            "--crash-at",
            "version_renamed",
        )
        self.assertEqual(crash.returncode, 197, crash.stderr)
        manifest = Store(self.root).load_manifest()
        self.assertEqual(
            [segment.kind for segment in manifest.segments], ["log"] * 8
        )
        self.assertEqual(self.store.snapshot().items(), expected)
        self.assertTrue(any(self.store.versions_dir.iterdir()))

    def test_cursor_only_checkpoint_recovers_deleted_only_run(self) -> None:
        changes = [(f"dead:{index:05d}", None) for index in range(3000)]
        self.store.write_batch(changes)
        crash = self.run_cli(
            "compact",
            str(self.root),
            "--part-bytes",
            "65536",
            "--crash-at",
            "cursor_checkpointed",
        )
        self.assertEqual(crash.returncode, 197, crash.stderr)
        final = self.run_cli("compact", str(self.root), "--part-bytes", "65536")
        self.assertEqual(final.returncode, 0, final.stderr)
        self.assertEqual(self.store.visible_items(), {})
        self._assert_no_duplicate_output()

    def _populate_large(self) -> dict[str, str]:
        expected: dict[str, str] = {}
        for batch in range(8):
            changes = []
            for index in range(120):
                key = f"key:{(batch * 17 + index) % 320:04d}"
                if (batch + index) % 11 == 0:
                    changes.append((key, None))
                    expected.pop(key, None)
                else:
                    value = f"{batch}:{index}:" + ("z" * 420)
                    changes.append((key, value))
                    expected[key] = value
            self.store.write_batch(changes)
        return expected

    def _assert_complete_either_boundary(
        self, expected: dict[str, str], phase: str
    ) -> None:
        try:
            manifest = Store(self.root).load_manifest()
            has_version = any(
                segment.kind == "version" for segment in manifest.segments
            )
            if phase in ("manifest_replaced", "job_committed"):
                self.assertTrue(has_version)
            else:
                self.assertFalse(has_version)
            self.assertEqual(Store(self.root).snapshot().items(), expected)
        except Exception as exc:
            self.fail(f"old manifest became unreadable after crash: {exc}")

    def _assert_compacted_exactly(self, expected: dict[str, str]) -> None:
        store = Store(self.root)
        manifest = store.load_manifest()
        self.assertEqual(len(manifest.segments), 1)
        self.assertEqual(manifest.segments[0].kind, "version")
        self.assertEqual(store.snapshot().items(), expected)
        self._assert_no_duplicate_output()
        self.assertEqual(store.validate()["records"], len(expected))

    def _assert_no_duplicate_output(self) -> None:
        store = Store(self.root)
        manifest = store.load_manifest()
        seen: set[str] = set()
        for segment in manifest.segments:
            if segment.kind != "version":
                continue
            for relative in segment.files:
                with open(store.resolve(relative), "rb") as handle:
                    for line in handle:
                        import json

                        record = json.loads(line)
                        self.assertNotIn(record["key"], seen)
                        seen.add(record["key"])
                        self.assertEqual(record["op"], "put")


if __name__ == "__main__":
    unittest.main()
