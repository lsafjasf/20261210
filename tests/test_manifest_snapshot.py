import unittest

from lsm_compaction import LSMStore, Manifest, QueryError


class ManifestSnapshotTest(unittest.TestCase):
    def test_empty_store_read_does_not_raise_index_error(self) -> None:
        store = LSMStore(shard_count=4)
        for key in range(8):
            with self.assertRaises(QueryError):
                store.get(key)

    def test_manifest_without_shards_still_serves_snapshot(self) -> None:
        manifest = Manifest()
        self.assertEqual(manifest.current_snapshot().active_by_shard, ())
        self.assertEqual(manifest.active_level_files(shard=2, level=0), [])
        self.assertEqual(manifest.temp_bytes(), 0)


if __name__ == "__main__":
    unittest.main()
