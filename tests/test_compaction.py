from __future__ import annotations

import json
from pathlib import Path

from compaction import CompactionConfig, Compactor

from tests.helpers import StoreTest


class CompactionTests(StoreTest):
    def test_compaction_converges_deletes_and_deduplicates(self) -> None:
        expected = self.populate()
        self.assertEqual(self.store.visible_items(), expected)
        result = Compactor(
            self.store,
            CompactionConfig(part_target_bytes=64 * 1024, verify_parts=True),
        ).compact()
        self.assertTrue(result.committed)
        self.assertEqual(self.store.visible_items(), expected)
        self.assertGreater(result.tombstones_dropped, 0)
        self.assertEqual(result.records_out, len(expected))
        self.assertEqual(result.bytes_out, sum(part.bytes for part in self._parts()))

    def test_output_parts_have_unique_sorted_keys(self) -> None:
        expected = self.populate()
        result = Compactor(
            self.store,
            CompactionConfig(part_target_bytes=64 * 1024),
        ).compact()
        self.assertGreater(result.parts, 1)
        seen: list[str] = []
        for path in self._part_paths():
            with open(path, "rb") as handle:
                for line in handle:
                    record = json.loads(line)
                    self.assertEqual(record["op"], "put")
                    seen.append(record["key"])
        self.assertEqual(len(seen), len(set(seen)))
        self.assertEqual(seen, sorted(seen))
        self.assertEqual(set(seen), set(expected))

    def test_second_run_is_idempotent(self) -> None:
        self.populate()
        first = Compactor(self.store).compact()
        version_dirs = set(self.store.versions_dir.iterdir())
        second = Compactor(self.store).compact()
        self.assertTrue(second.already_compacted)
        self.assertEqual(second.generation, first.generation)
        self.assertEqual(set(self.store.versions_dir.iterdir()), version_dirs)

    def test_tombstones_can_be_retained_without_becoming_visible(self) -> None:
        self.store.put("gone", "old")
        self.store.delete("gone")
        result = Compactor(
            self.store,
            CompactionConfig(drop_tombstones=False, verify_parts=True),
        ).compact()
        self.assertIsNone(self.store.snapshot().get("gone"))
        records = list(self.store.snapshot().iter_items())
        self.assertIn("gone", [key for key, record in records if record.op == "del"])
        self.assertEqual(result.tombstones_dropped, 0)

    def test_concurrent_tail_writes_survive_commit(self) -> None:
        expected = self.populate()
        holder: dict[str, bool] = {"written": False}

        class TailWriter(Compactor):
            def _finish_part(self, *args: object, **kwargs: object):
                part = super()._finish_part(*args, **kwargs)
                if not holder["written"]:
                    self.store.put("late:key", "new-version")
                    expected["late:key"] = "new-version"
                    holder["written"] = True
                return part

        result = TailWriter(
            self.store, CompactionConfig(part_target_bytes=64 * 1024)
        ).compact()
        self.assertTrue(result.committed)
        manifest = self.store.load_manifest()
        self.assertEqual(
            [segment.kind for segment in manifest.segments], ["version", "log"]
        )
        self.assertEqual(self.store.visible_items(), expected)

    def test_snapshot_taken_before_commit_stays_readable(self) -> None:
        expected = self.populate()
        old = self.store.snapshot()
        Compactor(self.store).compact()
        self.assertEqual(old.items(), expected)
        self.assertLess(old.generation, self.store.load_manifest().generation)

    def test_delete_only_dataset_publishes_one_empty_part(self) -> None:
        self.store.write_batch([("x", None), ("y", None), ("z", None)])
        expected = self.store.visible_items()
        result = Compactor(self.store).compact()
        self.assertEqual(self.store.visible_items(), expected)
        self.assertEqual(result.records_out, 0)
        self.assertEqual(len(self._parts()), 1)
        self.assertEqual(self._parts()[0].records, 0)

    def _part_paths(self) -> list[Path]:
        version = self.store.load_manifest().segments[0]
        return [self.root / relative for relative in version.files]

    def _parts(self):
        from compaction.model import JobState

        state_path = next(self.store.jobs_dir.glob("*/state.json"))
        state = JobState.from_obj(json.loads(state_path.read_text()))
        return state.parts
