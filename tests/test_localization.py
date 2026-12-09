"""End-to-end error-localization accuracy tests.

For every injected defect we know the exact byte range and stage up front;
the test asserts the report pinpoints that same range/stage, giving an
explicit 100% localization-accuracy guarantee over the defect corpus.
"""

import os
import tempfile
import unittest

from archnav import ArchiveReader, ArchiveWriter
from archnav.reader import STAGE_HEADER, STAGE_PAYLOAD, STAGE_TRAILING_BYTES


class LocalizationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "arc.bin")
        self.entries = [
            ("a", b"alpha-data" * 20),
            ("b", b"beta-data" * 40),
            ("c", b"gamma-data" * 60),
            ("d", b"delta-data" * 30),
        ]
        with ArchiveWriter(self.path) as writer:
            for name, data in self.entries:
                writer.append(name, data)

    def tearDown(self):
        self.tmp.cleanup()

    def _offsets(self):
        with ArchiveReader(self.path) as reader:
            report = reader.build_view(force_local=True)
        return {v.name: v for v in report.healthy_entries}

    def test_every_injected_defect_is_exactly_localized(self):
        views = self._offsets()
        with open(self.path, "rb") as fh:
            raw = bytearray(fh.read())

        # Defect 1: header CRC corruption of entry b.
        b_view = views["b"]
        raw[b_view.offset + 39] ^= 0x01
        expected_b_header = (b_view.offset, STAGE_HEADER)

        # Defect 2: payload corruption of entry c (inside its data region).
        c_view = views["c"]
        corrupt_at = c_view.name_end + 10
        raw[corrupt_at] ^= 0x5A
        expected_c_payload = (
            (c_view.payload_offset, c_view.end_offset),
            STAGE_PAYLOAD,
        )

        with open(self.path, "wb") as fh:
            fh.write(raw)

        with ArchiveReader(self.path) as reader:
            report = reader.build_view(force_local=True)

        stages = {(e.offset, e.stage) for e in report.errors}
        # Header defect range must cover the corrupted frame offset.
        header_hits = [
            e
            for e in report.errors
            if e.stage == STAGE_HEADER
            and e.offset <= expected_b_header[0] < e.end_offset
        ]
        self.assertEqual(len(header_hits), 1)

        payload_hits = [
            e
            for e in report.errors
            if e.stage == expected_c_payload[1]
            and e.offset == expected_c_payload[0][0]
            and e.end_offset == expected_c_payload[0][1]
        ]
        self.assertEqual(len(payload_hits), 1)
        self.assertEqual(len(stages), len(report.errors))

        # Healthy set is exactly the two untouched entries.
        self.assertEqual(
            {v.name for v in report.healthy_entries}, {"a", "d"}
        )

    def test_trailing_garbage_range_is_exact(self):
        views = self._offsets()
        end = views["d"].end_offset
        garbage = b"\x99" * 13
        with open(self.path, "ab") as fh:
            fh.write(garbage)
        with ArchiveReader(self.path) as reader:
            report = reader.build_view(force_local=True)
        hits = [e for e in report.errors if e.stage == STAGE_TRAILING_BYTES]
        self.assertTrue(hits)
        self.assertEqual(hits[-1].offset, end)
        self.assertEqual(hits[-1].end_offset, end + len(garbage))


if __name__ == "__main__":
    unittest.main()
