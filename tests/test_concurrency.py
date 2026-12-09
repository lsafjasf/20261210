import tempfile
import threading
import unittest

from versionstore import Store


class ConcurrencyTest(unittest.TestCase):
    def test_concurrent_writers_keep_monotonic_versions(self):
        tmp = tempfile.mkdtemp()
        errors = []

        def worker(store, prefix):
            try:
                for i in range(200):
                    store.put(("k-%s-%04d" % (prefix, i)).encode(), b"v")
            except Exception as exc:  # pragma: no cover - test failure path
                errors.append(exc)

        with Store(tmp, memtable_entries=64, compaction_threshold=2) as store:
            threads = [threading.Thread(target=worker, args=(store, str(n))) for n in range(4)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            store.wait_compaction()
            store.flush()
            self.assertEqual(errors, [])
            snapshot = store.snapshot()
            rows = snapshot.scan()
            keys = [key for key, _ in rows]
            self.assertEqual(len(keys), len(set(keys)))
            self.assertEqual(len(keys), 800)
            snapshot.close()

    def test_reads_while_compacting_never_go_stale(self):
        tmp = tempfile.mkdtemp()
        stop = threading.Event()
        errors = []

        with Store(tmp, memtable_entries=32, compaction_threshold=2) as store:
            def writer():
                i = 0
                while not stop.is_set():
                    store.put(b"hot", ("rev-%d" % i).encode())
                    store.put(b"cold-%05d" % i, b"x")
                    i += 1

            thread = threading.Thread(target=writer)
            thread.start()
            try:
                for _ in range(500):
                    with store.snapshot() as snap:
                        value = snap.get(b"hot")
                        again = snap.get(b"hot")
                        if value != again or value is None:
                            errors.append("non-repeatable snapshot read")
            finally:
                stop.set()
                thread.join()
                store.wait_compaction()
        self.assertEqual(errors, [])


if __name__ == "__main__":
    unittest.main()
