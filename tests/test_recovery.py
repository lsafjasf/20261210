"""Local-navigation recovery and precise error localization tests."""

import os
import tempfile
import unittest

from archnav import ArchiveReader, ArchiveWriter
from archnav.reader import (
    STAGE_HEADER,
    STAGE_PAYLOAD,
    STAGE_TAIL_INDEX,
    STAGE_TRAILING_BYTES,
)


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "arc.bin")
        self.entries = [
            ("e0", b"zero" * 10),
            ("e1", b"one" * 100),
            ("e2", b"two" * 200),
            ("e3", b"three" * 50),
            ("e4", b"four" * 77),
        ]
        with ArchiveWriter(self.path) as writer:
            for name, data in self.entries:
                writer.append(name, data)
            writer.finalize()
        with open(self.path, "rb") as fh:
            self.original = fh.read()

    def tearDown(self):
        self.tmp.cleanup()

    def _rewrite(self, data: bytes) -> None:
        with open(self.path, "wb") as fh:
            fh.write(data)

    def _frame_offsets(self):
        with ArchiveReader(self.path) as reader:
            report = reader.build_view(force_local=True)
        return {v.name: v.offset for v in report.healthy_entries}

    def test_truncated_tail_index_falls_back_to_local(self):
        cut = len(self.original) - 7
        self._rewrite(self.original[:cut])
        with ArchiveReader(self.path) as reader:
            report = reader.build_view()
        self.assertEqual(report.mode, "local")
        self.assertEqual(report.healthy_count, len(self.entries))
        self.assertTrue(
            any(e.stage == STAGE_TAIL_INDEX for e in report.errors)
        )
        # The defect range must end exactly at the truncated file boundary.
        tail_errors = [e for e in report.errors if e.stage == STAGE_TAIL_INDEX]
        self.assertTrue(
            all(e.end_offset == cut for e in tail_errors)
        )

    def test_partial_tail_index_with_intact_footer_is_reported(self):
        # Keep the footer magic present but corrupt the index region CRC so
        # the tail index is verifiably incomplete/inconsistent.
        damaged = bytearray(self.original)
        index_start = len(self.original) - 32 - 5 * 20
        damaged[index_start] ^= 0xFF
        self._rewrite(bytes(damaged))
        with ArchiveReader(self.path) as reader:
            report = reader.build_view()
        self.assertEqual(report.mode, "local")
        self.assertEqual(report.healthy_count, len(self.entries))
        self.assertTrue(
            any(e.stage == STAGE_TAIL_INDEX for e in report.errors)
        )

    def test_torn_tail_footer_still_recovers_all_entries(self):
        damaged = bytearray(self.original)
        damaged[-1] ^= 0xFF
        self._rewrite(bytes(damaged))
        with ArchiveReader(self.path) as reader:
            report = reader.build_view()
        self.assertEqual(report.mode, "local")
        self.assertEqual(
            sorted(v.name for v in report.healthy_entries),
            sorted(name for name, _ in self.entries),
        )

    def test_corrupt_header_is_localized_and_skipped(self):
        offsets = self._frame_offsets()
        target = offsets["e2"]
        damaged = bytearray(self.original)
        damaged[target + 38 + 1] ^= 0xFF  # flip a header CRC byte
        self._rewrite(bytes(damaged))
        with ArchiveReader(self.path) as reader:
            report = reader.build_view(force_local=True)
        healthy = {v.name for v in report.healthy_entries}
        self.assertNotIn("e2", healthy)
        self.assertEqual(healthy, {"e0", "e1", "e3", "e4"})
        header_errors = [e for e in report.errors if e.stage == STAGE_HEADER]
        self.assertTrue(header_errors)
        self.assertTrue(
            any(e.offset <= target < e.end_offset for e in header_errors)
        )

    def test_payload_corruption_is_localized_to_payload_range(self):
        offsets = self._frame_offsets()
        target = offsets["e1"]
        damaged = bytearray(self.original)
        # Flip a byte well inside the payload (after 48-byte header + name).
        damaged[target + 60] ^= 0xA5
        self._rewrite(bytes(damaged))
        with ArchiveReader(self.path) as reader:
            report = reader.build_view(force_local=True)
        healthy = {v.name for v in report.healthy_entries}
        self.assertNotIn("e1", healthy)
        payload_errors = [e for e in report.errors if e.stage == STAGE_PAYLOAD]
        self.assertEqual(len(payload_errors), 1)
        err = payload_errors[0]
        self.assertGreaterEqual(err.offset, target + 48)
        self.assertIn("payload CRC", err.reason)

    def test_garbage_between_frames_resynchronizes(self):
        offsets = self._frame_offsets()
        boundary = offsets["e3"]
        damaged = (
            self.original[:boundary]
            + b"\x00\x11\x22garbage-padding\xff\xfe"
            + self.original[boundary:]
        )
        self._rewrite(damaged)
        with ArchiveReader(self.path) as reader:
            report = reader.build_view(force_local=True)
        healthy = {v.name for v in report.healthy_entries}
        self.assertEqual(healthy, {name for name, _ in self.entries})
        self.assertTrue(
            any(e.stage == STAGE_TRAILING_BYTES for e in report.errors)
        )

    def test_truncated_final_frame_reports_trailing_bytes(self):
        offsets = self._frame_offsets()
        last = offsets["e4"]
        self._rewrite(self.original[: last + 20])
        with ArchiveReader(self.path) as reader:
            report = reader.build_view(force_local=True)
        healthy = {v.name for v in report.healthy_entries}
        self.assertEqual(healthy, {"e0", "e1", "e2", "e3"})
        self.assertTrue(
            any(e.stage == STAGE_TAIL_INDEX or e.stage == STAGE_TRAILING_BYTES
                for e in report.errors)
        )

    def test_all_healthy_entries_remain_independently_verifiable(self):
        offsets = self._frame_offsets()
        target = offsets["e2"]
        damaged = bytearray(self.original)
        damaged[target + 60] ^= 0x0F
        self._rewrite(bytes(damaged))
        with ArchiveReader(self.path) as reader:
            report = reader.build_view(force_local=True)
            for view in report.healthy_entries:
                name, data = reader.read_entry(view)
                expected = dict(self.entries)[name]
                self.assertEqual(data, expected)


if __name__ == "__main__":
    unittest.main()
