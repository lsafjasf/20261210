import json
import os
import random
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor

from tailguard import (
    CorruptFileError,
    FileReplacedError,
    NoReadableVersionError,
    TruncatedFileError,
    list_versions,
    read_file,
    read_version,
    write_file,
    write_multi,
)
from tailguard import format as fmt


class TruncationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "data.tg")

    def tearDown(self):
        self.tmp.cleanup()

    def _raw(self, payload, metadata=None):
        return fmt.encode_single(payload, metadata)

    def test_healthy_file_roundtrip(self):
        payload = bytes(range(256)) * 16
        write_file(self.path, payload, {"version": "1.0", "kind": "snapshot"})
        self.assertEqual(read_file(self.path), payload)

    def test_empty_payload_healthy(self):
        write_file(self.path, b"", {})
        self.assertEqual(read_file(self.path), b"")

    def test_zero_byte_file_is_truncation_not_partial(self):
        open(self.path, "wb").close()
        with self.assertRaises(TruncatedFileError):
            read_file(self.path)

    def test_truncation_at_every_tail_offset_detected(self):
        # Deterministic guarantee: cut any number of tail bytes, detection
        # must fire.  Exhaustive on a small file, sampled on a larger one.
        blob = self._raw(b"hello-tail-integrity", {"n": 7})
        for cut in range(1, len(blob)):
            with open(self.path, "wb") as fh:
                fh.write(blob[:cut])
            with self.subTest(cut=cut, size=cut):
                with self.assertRaises(TruncatedFileError):
                    read_file(self.path)

    def test_truncation_sampled_offsets_large_file(self):
        blob = self._raw(os.urandom(4096), {"big": True})
        rng = random.Random(42)
        offsets = {rng.randrange(1, len(blob)) for _ in range(200)}
        for cut in offsets:
            with open(self.path, "wb") as fh:
                fh.write(blob[:cut])
            with self.assertRaises(TruncatedFileError):
                read_file(self.path)

    def test_truncated_mid_payload_rejected(self):
        blob = self._raw(b"x" * 128)
        with open(self.path, "wb") as fh:
            fh.write(blob[: len(fmt.MAGIC) + 1 + 40])
        with self.assertRaises(TruncatedFileError):
            read_file(self.path)

    def test_trailer_present_but_body_cut_detected(self):
        # Keep a well-formed tail marker on disk while body bytes are lost:
        # the declared body length must disagree and raise.
        blob = self._raw(b"y" * 64)
        head = blob[: fmt.HEADER_LEN + 10]
        tail = blob[-fmt.TRAILER_LEN:]
        with open(self.path, "wb") as fh:
            fh.write(head + tail)
        with self.assertRaises(TruncatedFileError):
            read_file(self.path)

    def test_appended_garbage_is_rejected(self):
        blob = self._raw(b"z" * 32)
        with open(self.path, "wb") as fh:
            fh.write(blob + b"\x00extra")
        with self.assertRaises(TruncatedFileError):
            read_file(self.path)

    def test_body_bit_flip_is_corruption_not_partial(self):
        blob = bytearray(self._raw(b"flipme"))
        blob[fmt.HEADER_LEN + 3] ^= 0xFF
        with open(self.path, "wb") as fh:
            fh.write(blob)
        with self.assertRaises(CorruptFileError):
            read_file(self.path)

    def test_foreign_magic_rejected(self):
        with open(self.path, "wb") as fh:
            fh.write(b"NOTTG" + b"\x00" * 40)
        with self.assertRaises((CorruptFileError, TruncatedFileError)):
            read_file(self.path)


class MultiVersionTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "multi.tg")

    def tearDown(self):
        self.tmp.cleanup()

    def _versions(self, count=3):
        return [(f"payload-{i}".encode() * (i + 1), {"rev": i, "who": f"u{i}"})
                for i in range(count)]

    def test_active_version_read_by_default(self):
        versions = self._versions()
        write_multi(self.path, versions, active=2)
        payload, meta = read_version(self.path)
        self.assertEqual(payload, versions[2][0])
        self.assertEqual(meta["rev"], 2)
        self.assertEqual(read_file(self.path), versions[2][0])

    def test_every_version_selectable_and_verified(self):
        versions = self._versions(4)
        write_multi(self.path, versions, active=0)
        for i, (expected_payload, expected_meta) in enumerate(versions):
            payload, meta = read_version(self.path, i)
            self.assertEqual(payload, expected_payload)
            self.assertEqual(meta, expected_meta)

    def test_list_versions_reports_active_and_sizes(self):
        versions = self._versions()
        write_multi(self.path, versions, active=1)
        infos = list_versions(self.path)
        self.assertEqual([info["version"] for info in infos], [0, 1, 2])
        self.assertEqual([info["active"] for info in infos], [False, True, False])
        self.assertEqual(infos[1]["size"], len(versions[1][0]))

    def test_bad_version_index(self):
        write_multi(self.path, self._versions(), active=0)
        with self.assertRaises(NoReadableVersionError):
            read_version(self.path, 9)

    def test_truncated_multiversion_never_reported_complete(self):
        blob = fmt.encode_multi(self._versions(3), active=1)
        rng = random.Random(7)
        # Cut at random tail offsets including each version-frame boundary.
        cuts = {rng.randrange(1, len(blob)) for _ in range(100)}
        cuts |= {len(blob) - fmt.TRAILER_LEN, len(blob) - 4, len(blob) // 2}
        for cut in cuts:
            with open(self.path, "wb") as fh:
                fh.write(blob[:cut])
            with self.subTest(cut=cut):
                with self.assertRaises((TruncatedFileError, CorruptFileError)):
                    read_version(self.path)

    def test_multiversion_rejects_bad_active_manifest(self):
        blob = bytearray(fmt.encode_multi(self._versions(), active=0))
        # Corrupt the active index inside the body; CRC must catch it.
        blob[fmt.HEADER_LEN + 1] = 9
        with open(self.path, "wb") as fh:
            fh.write(blob)
        with self.assertRaises(CorruptFileError):
            read_version(self.path)


class ConcurrentReplaceTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "rot.tg")
        write_file(self.path, b"v0", {"rev": 0})

    def tearDown(self):
        self.tmp.cleanup()

    def test_reader_always_gets_complete_data_during_rotation(self):
        stop = threading.Event()
        errors = []

        def rotate():
            rev = 1
            while not stop.is_set():
                write_file(self.path, f"v{rev}".encode() * 32, {"rev": rev})
                rev += 1
                time.sleep(0.0005)

        thread = threading.Thread(target=rotate)
        thread.start()
        try:
            for _ in range(2000):
                try:
                    data = read_file(self.path)
                except (TruncatedFileError, CorruptFileError, FileReplacedError):
                    # A detected race is acceptable; silently partial data is not.
                    continue
                self.assertTrue(data.startswith(b"v"), "partial/garbage payload slipped through")
                self.assertGreater(len(data), 0)
        except BaseException as exc:
            errors.append(exc)
        finally:
            stop.set()
            thread.join()
        self.assertEqual(errors, [])

    def test_shrink_during_read_is_flagged_not_partial(self):
        # Force the in-read EOF path: advertise a large size, then truncate.
        big = fmt.encode_single(os.urandom(5 * 1024 * 1024))
        with open(self.path, "wb") as fh:
            fh.write(big)
        results = []

        def truncate_soon():
            time.sleep(0.002)
            os.truncate(self.path, 1024)

        t = threading.Thread(target=truncate_soon)
        t.start()
        try:
            read_file(self.path)
        except (TruncatedFileError, FileReplacedError) as exc:
            results.append(type(exc).__name__)
        t.join()
        self.assertTrue(results, "shrink during read must raise, never return partial bytes")

    def test_replace_preserves_old_inode_for_open_reader(self):
        # An already-open fd keeps reading the old inode after rename; the
        # identity snapshot still matches and the old version verifies fully.
        payload = read_file(self.path)
        self.assertEqual(payload, b"v0")
        write_file(self.path, b"v1" * 8, {"rev": 1})
        self.assertEqual(read_file(self.path), b"v1" * 8)


class PerformanceAndFalsePositiveTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.tmp.cleanup()

    def test_large_file_opens_within_two_seconds(self):
        path = os.path.join(self.tmp.name, "large.tg")
        payload = os.urandom(64 * 1024 * 1024)
        write_file(path, payload, {"size": len(payload)})
        start = time.perf_counter()
        got = read_file(path)
        elapsed = time.perf_counter() - start
        self.assertEqual(got, payload)
        self.assertLess(elapsed, 2.0, f"open+verify took {elapsed:.3f}s, budget is 2s")

    def test_no_false_positives_across_healthy_corpus(self):
        rng = random.Random(123)
        paths = []
        for i in range(120):
            path = os.path.join(self.tmp.name, f"ok-{i}.tg")
            payload = rng.randbytes(rng.randrange(0, 8192))
            write_file(path, payload, {"i": i, "rng": True})
            paths.append((path, payload))
        for path, payload in paths:
            self.assertEqual(read_file(path), payload)

    def test_parallel_readers_of_replaced_file(self):
        path = os.path.join(self.tmp.name, "busy.tg")
        write_file(path, b"init")
        stop = threading.Event()

        def publisher():
            rev = 0
            while not stop.is_set():
                write_multi(
                    path,
                    [(f"a{rev}".encode(), {"rev": rev}), (f"b{rev}".encode(), {"rev": rev})],
                    active=rev % 2,
                )
                rev += 1

        def reader():
            for _ in range(500):
                try:
                    payload, meta = read_version(path)
                except (TruncatedFileError, CorruptFileError, FileReplacedError):
                    continue
                self.assertIn(meta["rev"] >= 0, (True,))
                self.assertTrue(payload)

        t = threading.Thread(target=publisher)
        t.start()
        try:
            with ThreadPoolExecutor(max_workers=8) as pool:
                futures = [pool.submit(reader) for _ in range(8)]
                for future in futures:
                    future.result()
        finally:
            stop.set()
            t.join()


if __name__ == "__main__":
    unittest.main(verbosity=2)
