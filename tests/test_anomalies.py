from __future__ import annotations

import unittest

from walreplay import encode_record, recover_wal, scan_wal

from .helpers import make_frames


def _anomaly_blob() -> bytes:
    frames = make_frames(20)
    parts = []
    for lsn, frame in enumerate(frames, start=1):
        if lsn == 5:
            continue
        if lsn == 8:
            damaged = bytearray(frame)
            damaged[-1] ^= 1
            parts.append(bytes(damaged))
            continue
        if lsn == 12:
            parts.append(frame[:-6])
            continue
        if lsn == 15:
            parts.append(encode_record(15, 99, 0, b"key-15", b"conflicting"))
        parts.append(frame)
    return b"".join(parts)


class AnomalyTests(unittest.TestCase):
    def test_exact_locations(self) -> None:
        scan = scan_wal(_anomaly_blob(), expected_lsn_range=(1, 20))
        details = {(item.kind, item.lsn) for item in scan.anomalies}
        self.assertIn(("missing", 5), details)
        self.assertIn(("crc_mismatch", 8), details)
        self.assertIn(("truncated", 12), details)
        for item in scan.anomalies:
            if item.kind != "missing":
                self.assertIsNotNone(item.source_offset)
                self.assertGreaterEqual(item.source_offset, 0)

    def test_truncated_frame_resynchronises_to_next_frame(self) -> None:
        scan = scan_wal(_anomaly_blob(), expected_lsn_range=(1, 20))
        frames = [frame for frame in scan.frames if frame.record.lsn not in {8, 12}]
        self.assertIn(13, {frame.record.lsn for frame in frames})
        self.assertIn(14, {frame.record.lsn for frame in frames})

    def test_conflict_duplicate_is_reported_once(self) -> None:
        result = recover_wal(_anomaly_blob(), expected_lsn_range=(1, 20))
        conflicts = [item for item in result.anomalies if item.kind == "conflict_duplicate"]
        self.assertEqual([(item.kind, item.lsn) for item in conflicts], [("conflict_duplicate", 15)])

    def test_duplicate_same_payload_is_benign(self) -> None:
        frames = make_frames(6)
        blob = b"".join(frames + [frames[2]])
        result = recover_wal(blob, expected_lsn_range=(1, 6))
        self.assertEqual(result.anomalies, [])
        self.assertEqual(result.engine.stats.duplicates, 1)


if __name__ == "__main__":
    unittest.main()
