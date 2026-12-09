from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from walreplay import encode_record, recover_wal
from walreplay.engine import ReplayEngine
from walreplay.types import WalRecord

from .helpers import make_frames, shuffle_frames


class DeterminismTests(unittest.TestCase):
    def test_many_arrival_orders_converge(self) -> None:
        frames = make_frames(200)
        expected = recover_wal(b"".join(frames), expected_lsn_range=(1, 200)).state_digest
        for seed in (7, 19, 31, 43):
            result = recover_wal(
                shuffle_frames(frames, seed),
                expected_lsn_range=(1, 200),
                restart_points=[66, 133],
            )
            self.assertEqual(result.state_digest, expected, seed)
            self.assertEqual(result.restart_count, 2)

    def test_conflicting_lsn_canonical_choice_is_order_free(self) -> None:
        first = WalRecord(3, 1, 2, b"same-key", b"alpha")
        second = WalRecord(3, 2, 2, b"same-key", b"bravo")
        third = WalRecord(4, 2, 3, b"same-key", b"later")
        left = ReplayEngine()
        right = ReplayEngine()
        for record in (first, second, third):
            left.apply(record)
        for record in (second, first, third):
            right.apply(record)
        self.assertEqual(left.state_digest(), right.state_digest())
        self.assertEqual(left.state_view(), right.state_view())

    def test_conflict_with_different_keys_also_converges(self) -> None:
        a = WalRecord(1, 1, 0, b"key-a", b"value-a")
        b = WalRecord(1, 1, 1, b"key-b", b"value-b")
        left, right = ReplayEngine(), ReplayEngine()
        left.apply(a)
        left.apply(b)
        right.apply(b)
        right.apply(a)
        self.assertEqual(left.state_digest(), right.state_digest())

    def test_snapshot_round_trip_preserves_state_and_dedup(self) -> None:
        engine = ReplayEngine()
        for lsn in range(1, 60):
            engine.apply(
                WalRecord(lsn, lsn // 4, lsn % 4, f"k{lsn % 9}".encode(), f"v{lsn}".encode())
            )
        engine.apply(WalRecord(3, 1, 2, b"k3", b"different"))
        digest = engine.state_digest()
        restored = ReplayEngine.from_snapshot(json.loads(json.dumps(engine.to_snapshot())))
        self.assertEqual(restored.state_digest(), digest)
        before_frames = restored.stats.frames
        restored.apply(WalRecord(3, 1, 2, b"k3", b"different"))
        self.assertEqual(restored.stats.frames, before_frames + 1)
        self.assertEqual(restored.state_digest(), digest)

    def test_checkpoint_file_resumes_after_snapshot(self) -> None:
        frames = make_frames(90)
        expected = recover_wal(b"".join(frames), expected_lsn_range=(1, 90)).state_digest
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temp:
            result = recover_wal(
                shuffle_frames(frames, 77),
                expected_lsn_range=(1, 90),
                restart_points=[30, 60],
                checkpoint_dir=temp,
            )
            self.assertEqual(result.state_digest, expected)
            self.assertTrue((Path(temp) / "checkpoint-2.json").exists())


if __name__ == "__main__":
    unittest.main()
