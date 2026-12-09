from __future__ import annotations

from pathlib import Path

from compaction import Record
from compaction.errors import CorruptStoreError

from tests.helpers import StoreTest


class StorageTests(StoreTest):
    def test_put_get_delete_and_snapshot_pinning(self) -> None:
        self.store.put("a", "one")
        snapshot = self.store.snapshot()
        self.assertEqual(snapshot.get("a"), "one")
        self.store.put("a", "two")
        self.store.delete("b")
        self.assertEqual(snapshot.get("a"), "one")
        self.assertEqual(self.store.snapshot().get("a"), "two")
        self.assertIsNone(self.store.snapshot().get("b"))

    def test_sorted_segment_and_latest_sequence_wins(self) -> None:
        self.store.append_records(
            [
                Record("z", 1, "put", "old"),
                Record("a", 2, "put", "first"),
                Record("z", 3, "put", "new"),
            ]
        )
        self.assertEqual(self.store.visible_items(), {"a": "first", "z": "new"})
        self.assertEqual(self.store.validate()["records"], 3)

    def test_manifest_rejects_paths_outside_root(self) -> None:
        manifest = self.store.load_manifest().to_obj()
        manifest["segments"] = [
            {
                "id": "bad",
                "kind": "log",
                "files": ["../../etc/passwd"],
                "record_count": 1,
                "min_seq": 0,
                "max_seq": 0,
                "min_key": "a",
                "max_key": "a",
            }
        ]
        from compaction.fsutil import atomic_write_json

        atomic_write_json(self.root / "manifest.json", manifest)
        with self.assertRaises(CorruptStoreError):
            self.store.load_manifest()

    def test_missing_segment_is_not_silently_ignored(self) -> None:
        ref = self.store.put("a", "one")
        Path(self.root / ref.files[0]).unlink()
        with self.assertRaises(CorruptStoreError):
            self.store.load_manifest()

    def test_append_rejects_sequence_regression(self) -> None:
        self.store.put("a", "one")
        with self.assertRaises(CorruptStoreError):
            self.store.append_records([Record("a", 0, "put", "stale")])
