"""Reader equivalence, quarantine and guarded-access tests."""

import os
import tempfile
import unittest

from stringtable import (
    BaselineStringTable,
    CheckedBuffer,
    PrecheckFailed,
    PrecheckedStringTable,
    StringTableBuilder,
    StringTableDefectError,
    read_table_file,
    precheck_offsets,
)


def make_corpus(count=200, seed=20261210):
    import random

    rng = random.Random(seed)
    words = ["alpha", "beta", "gamma", "delta", "epsilon", "字符串", "偏移", "预检"]
    strings = []
    builder = StringTableBuilder()
    for i in range(count):
        if i % 7 == 0:
            text = f"{words[i % len(words)]}-{i:05d}-" + "x" * rng.randrange(1, 40)
        else:
            text = "".join(rng.choice("abcdefghijklmnopqrstuvwxyz0123456789-")
                           for _ in range(rng.randrange(8, 80)))
        strings.append(text)
        builder.add(text)
    data, offsets = builder.build()
    return strings, data, offsets


class ReaderEquivalenceTests(unittest.TestCase):
    def setUp(self):
        self.strings, self.data, self.offsets = make_corpus()
        self.baseline = BaselineStringTable(self.data, self.offsets)
        self.prechecked = PrecheckedStringTable(self.data, self.offsets)

    def test_exhaustive_reads_match_originals(self):
        self.assertTrue(self.prechecked.precheck_ok)
        for i, expected in enumerate(self.strings):
            self.assertEqual(self.prechecked.get_str(i), expected)
            self.assertEqual(self.baseline.get_str(i), expected)
            self.assertEqual(bytes(self.prechecked.get_bytes(i)), expected.encode())

    def test_random_access_stream_matches_baseline(self):
        import random

        rng = random.Random(424242)
        indices = [rng.randrange(len(self.strings)) for _ in range(5000)]
        base_checksum = 0
        pre_checksum = 0
        for i in indices:
            b = bytes(self.baseline.get_bytes(i))
            p = bytes(self.prechecked.get_bytes(i))
            self.assertEqual(p, b)
            base_checksum ^= len(b) * (i + 1)
            pre_checksum ^= len(p) * (i + 1)
        self.assertEqual(base_checksum, pre_checksum)
        self.assertEqual(self.prechecked.buffer.oob_attempts, 0)

    def test_index_out_of_range(self):
        for reader in (self.baseline, self.prechecked):
            with self.assertRaises(IndexError):
                reader.get_bytes(len(self.strings))
            with self.assertRaises(IndexError):
                reader.get_bytes(-1)

    def test_utf8_multibyte_round_trip(self):
        builder = StringTableBuilder()
        builder.add("你好，世界")
        builder.add("Πυθαγόρας")
        data, offsets = builder.build()
        reader = PrecheckedStringTable(data, offsets)
        self.assertEqual(reader.get_str(0), "你好，世界")
        self.assertEqual(reader.get_str(1), "Πυθαγόρας")


class QuarantineTests(unittest.TestCase):
    def test_reversed_table_serves_legal_entries_and_quarantines_edge(self):
        strings, data, offsets = make_corpus(count=120, seed=7)
        victim = 40
        mutated = list(offsets)
        mutated[victim] = mutated[victim - 1] - 1
        report = precheck_offsets(len(data), mutated)
        self.assertFalse(report.ok)
        reader = PrecheckedStringTable(data, mutated, report=report)
        self.assertEqual(reader.buffer.oob_attempts, 0)

        legal = 0
        for i, expected in enumerate(strings):
            if i in report.blocked_indices():
                self.assertFalse(reader.is_readable(i))
                with self.assertRaises(StringTableDefectError) as ctx:
                    reader.get_bytes(i)
                self.assertIs(ctx.exception.defect, report.reason_for(i))
                self.assertIsNone(reader.read_safe(i))
            else:
                self.assertTrue(reader.is_readable(i))
                self.assertEqual(reader.get_str(i), expected)
                legal += 1

        # The reverse edge compromises exactly two entries.
        self.assertEqual(report.blocked_indices(), frozenset({victim - 1, victim}))
        self.assertEqual(legal, len(strings) - 2)
        self.assertEqual(reader.buffer.oob_attempts, 0)

    def test_strict_mode_refuses_corrupt_table(self):
        builder = StringTableBuilder()
        builder.add_many(["a", "bb", "ccc"])
        payload, offs = builder.build()
        mutated = list(offs)
        mutated[2] = len(payload) + 9
        with self.assertRaises(PrecheckFailed) as ctx:
            PrecheckedStringTable(payload, mutated, strict=True)
        self.assertGreaterEqual(ctx.exception.report.defect_count, 1)

    def test_truncated_table_quarantines_suffix(self):
        strings, data, offsets = make_corpus(count=80, seed=11)
        crossing = 30
        cut = offsets[crossing] + 7
        truncated = data[:cut]
        report = precheck_offsets(len(truncated), offsets)
        reader = PrecheckedStringTable(truncated, offsets, report=report)
        for i in range(crossing):
            self.assertEqual(reader.get_str(i), strings[i])
        for i in range(crossing, len(strings)):
            with self.assertRaises(StringTableDefectError):
                reader.get_bytes(i)
        self.assertEqual(reader.buffer.oob_attempts, 0)


class GuardBufferTests(unittest.TestCase):
    def test_guard_rejects_and_counts_oob(self):
        buffer = CheckedBuffer(b"0123456789")
        self.assertEqual(bytes(buffer.slice(2, 5)), b"234")
        for start, end in ((-1, 3), (3, 2), (0, 11), (9, 12)):
            with self.assertRaises(Exception):
                buffer.slice(start, end)
        self.assertEqual(buffer.oob_attempts, 4)
        self.assertEqual(buffer.successful_slices, 1)
        self.assertEqual(buffer.range_checks, 5)


class FileIntegrationTests(unittest.TestCase):
    def test_builder_write_and_file_reader(self):
        builder = StringTableBuilder()
        builder.add_many(["file", "round", "trip"])
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "strings.stb")
            builder.write(path, width=4)
            loaded = read_table_file(path)
            report = precheck_offsets(len(loaded.data), loaded.offsets)
            self.assertTrue(report.ok)
            reader = PrecheckedStringTable(loaded.data, loaded.offsets)
            self.assertEqual([reader.get_str(i) for i in range(3)],
                             ["file", "round", "trip"])


if __name__ == "__main__":
    unittest.main()
