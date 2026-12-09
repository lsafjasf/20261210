from __future__ import annotations

import unittest

from walreplay import scan_wal
from walreplay.format import HEADER_SIZE

from .helpers import make_frames


class RoundTripTests(unittest.TestCase):
    def test_ordered_frames_round_trip(self) -> None:
        blob = b"".join(make_frames(32))
        scan = scan_wal(blob, expected_lsn_range=(1, 32))
        self.assertEqual(len(scan.frames), 32)
        self.assertEqual(scan.anomalies, [])
        self.assertEqual([frame.record.lsn for frame in scan.frames], list(range(1, 33)))
        self.assertEqual(scan.frames[0].source_offset, 0)
        self.assertEqual(scan.frames[1].source_offset, scan.frames[0].length)
        self.assertEqual(scan.frames[0].length, HEADER_SIZE + len(b"key-01") + len(b"value-1"))

    def test_empty_and_short_tail(self) -> None:
        self.assertEqual(scan_wal(b"").frames, [])
        frame = make_frames(1)[0]
        scan = scan_wal(frame[:-2], expected_lsn_range=(1, 1))
        self.assertEqual([item.kind for item in scan.anomalies], ["truncated"])
        self.assertEqual(scan.trailing_bytes, len(frame) - 2)


if __name__ == "__main__":
    unittest.main()
