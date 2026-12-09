import os
import tempfile
import unittest

from versionstore import Store


class StoreTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()

    def make_store(self, **kwargs):
        options = {"memtable_entries": 50, "compaction_threshold": 3, "auto_compact": False}
        options.update(kwargs)
        return Store(self.tmp, **options)

    def test_put_get_and_overwrite(self):
        with self.make_store() as store:
            store.put(b"k1", b"one")
            store.put(b"k1", b"two")
            store.put(b"k2", b"three")
            self.assertEqual(store.get(b"k1"), b"two")
            self.assertEqual(store.global_view.get(b"k2"), b"three")
            self.assertIsNone(store.get(b"missing"))

    def test_delete_is_tombstone(self):
        with self.make_store() as store:
            store.put(b"k", b"v")
            store.delete(b"k")
            self.assertIsNone(store.get(b"k"))
            store.flush()
            store.compact()
            self.assertIsNone(store.get(b"k"))

    def test_layers_collapse_to_unique_latest(self):
        with self.make_store() as store:
            for i in range(200):
                store.put(b"key-%03d" % (i % 40), b"v%d" % i)
            store.flush()
            for i in range(200):
                store.put(b"key-%03d" % (i % 40), b"w%d" % i)
            store.flush()
            store.compact()
            results = store.global_view.scan()
            keys = [key for key, _ in results]
            self.assertEqual(len(keys), len(set(keys)))
            self.assertEqual(store.get(b"key-007"), b"w167")
            self.assertEqual(len(store._runs), 1)

    def test_range_scan_bounds(self):
        with self.make_store() as store:
            for i in range(10):
                store.put(b"k%02d" % i, bytes([i]))
            store.flush()
            got = store.global_view.scan(b"k03", b"k07")
            self.assertEqual([key for key, _ in got], [b"k03", b"k04", b"k05", b"k06"])

    def test_snapshot_is_stable_across_writes_and_compaction(self):
        with self.make_store() as store:
            for i in range(100):
                store.put(b"k%03d" % i, b"old-%d" % i)
            store.flush()
            snap = store.snapshot()
            expected = {b"k%03d" % i: b"old-%d" % i for i in range(100)}
            for i in range(100):
                store.put(b"k%03d" % i, b"new-%d" % i)
            store.flush()
            store.compact()
            for i in range(100):
                self.assertEqual(snap.get(b"k%03d" % i), expected[b"k%03d" % i])
            self.assertEqual(dict(snap.scan()), expected)
            snap.close()

    def test_snapshot_pins_replaced_runs(self):
        with self.make_store() as store:
            store.put(b"a", b"1")
            store.flush()
            store.put(b"b", b"1")
            store.flush()
            snap = store.snapshot()
            pinned_ids = [run.run_id for run in store._runs]
            store.compact()
            self.assertTrue(all(run_id in store._obsolete for run_id in pinned_ids))
            self.assertEqual(snap.get(b"a"), b"1")
            snap.close()
            self.assertEqual(store._obsolete, {})
            for run_id in pinned_ids:
                self.assertFalse(os.path.exists(store._run_path(run_id)))

    def test_persistence_and_reopen(self):
        with self.make_store() as store:
            for i in range(120):
                store.put(b"p%03d" % i, b"%d" % i)
            store.flush()
            store.compact()
        with Store(self.tmp) as reopened:
            self.assertEqual(reopened.get(b"p042"), b"42")
            self.assertEqual(len(reopened.global_view.scan()), 120)

    def test_get_many_and_multi_get(self):
        with self.make_store() as store:
            store.put(b"a", b"1")
            store.put(b"b", b"2")
            store.delete(b"c")
            self.assertEqual(store.global_view.get_many([b"a", b"b", b"c"]), {b"a": b"1", b"b": b"2"})
            self.assertEqual(list(store.global_view.multi_get([b"a", b"c", b"b"])), [b"1", None, b"2"])


if __name__ == "__main__":
    unittest.main()
