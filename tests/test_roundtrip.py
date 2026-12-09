"""Round-trip and dual-mode reading tests."""

import os
import tempfile
import unittest

from archnav import ArchiveReader, ArchiveWriter


def make_archive(path, entries, finalize=True):
    with ArchiveWriter(path) as writer:
        for name, data in entries:
            writer.append(name, data)
        if finalize:
            writer.finalize()
    return path


class RoundTripTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "arc.bin")
        self.entries = [
            ("alpha", b"a" * 100),
            ("beta", b"bb" * 500),
            ("gamma", os.urandom(4096)),
            ("delta/name", b""),
        ]
        make_archive(self.path, self.entries)

    def tearDown(self):
        self.tmp.cleanup()

    def test_tail_mode_reads_all_entries(self):
        with ArchiveReader(self.path) as reader:
            report = reader.build_view()
            self.assertEqual(report.mode, "tail")
            self.assertEqual(report.healthy_count, len(self.entries))
            self.assertEqual(report.error_count, 0)
            for (name, data), view in zip(self.entries, report.healthy_entries):
                got_name, got_data = reader.read_entry(view)
                self.assertEqual(got_name, name)
                self.assertEqual(got_data, data)

    def test_local_mode_reads_all_healthy_entries(self):
        with ArchiveReader(self.path) as reader:
            report = reader.build_view(force_local=True)
            self.assertEqual(report.mode, "local")
            self.assertEqual(report.healthy_count, len(self.entries))
            self.assertEqual(report.error_count, 0)
            for (name, data), view in zip(self.entries, report.healthy_entries):
                got_name, got_data = reader.read_entry(view)
                self.assertEqual(got_name, name)
                self.assertEqual(got_data, data)

    def test_streaming_entry_bytes_match(self):
        with ArchiveReader(self.path) as reader:
            report = reader.build_view(force_local=True)
            view = report.healthy_entries[2]
            streamed = b"".join(reader.iter_entry_bytes(view))
            self.assertEqual(streamed, self.entries[2][1])

    def test_find_entry_by_name(self):
        with ArchiveReader(self.path) as reader:
            reader.build_view(force_local=True)
            view = reader.find("gamma")
            self.assertIsNotNone(view)
            self.assertIsNone(reader.find("missing"))

    def test_unfinalized_archive_uses_local_navigation(self):
        path = os.path.join(self.tmp.name, "noindex.bin")
        make_archive(path, self.entries, finalize=False)
        with ArchiveReader(path) as reader:
            report = reader.build_view()
            self.assertEqual(report.mode, "local")
            self.assertEqual(report.healthy_count, len(self.entries))
            self.assertEqual(report.error_count, 0)


if __name__ == "__main__":
    unittest.main()
