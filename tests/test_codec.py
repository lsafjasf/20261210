"""Correctness and fault-isolation tests for both codec variants."""

from __future__ import annotations

import os
import random
import struct
import tempfile
import unittest

from diffcodec import BaselineEncoder, BaselineReader, IsolatedEncoder, IsolatedReader
from diffcodec.isolated import (
    BCRC_SIZE,
    FRAME_PREFIX,
    HCRC_SIZE,
    HEADER_SIZE,
    MAGIC,
    WindowResult,
)


def frame_offsets(blob: bytes) -> list[tuple[int, int]]:
    offsets = []
    pos = 0
    while pos < len(blob):
        assert blob[pos:pos + 4] == MAGIC
        (blen,) = struct.unpack_from(
            "<I", blob, pos + HEADER_SIZE + HCRC_SIZE
        )
        offsets.append((pos, blen))
        pos += FRAME_PREFIX + blen + BCRC_SIZE
    return offsets


class RoundTripTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.dir = self._tmp.name

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def path(self, name: str) -> str:
        return os.path.join(self.dir, name)

    def test_isolated_roundtrip_small_windows(self) -> None:
        rng = random.Random(1)
        values = [rng.randint(-10**9, 10**9) for _ in range(2500)]
        path = self.path("iso.bin")
        IsolatedEncoder(window_size=64).encode_stream(iter(values), path)
        got = list(IsolatedReader(path).iter_values())
        self.assertEqual(got, values)

    def test_isolated_preserves_direction_and_zero_deltas(self) -> None:
        values = [10, 5, 5, 5, -3, -10, -10, 0, 0, 42]
        path = self.path("dir.bin")
        IsolatedEncoder(window_size=3).encode_stream(iter(values), path)
        got = list(IsolatedReader(path).iter_values())
        self.assertEqual(got, values)
        windows = list(IsolatedReader(path).iter_windows())
        self.assertTrue(all(w.ok for w in windows))
        # Windowing: [10,5,5] [5,-3,-10] [-10,0,0] [0,42]; each window
        # keeps its absolute base and the anchor of its predecessor.
        self.assertEqual([w.values[0] for w in windows], [10, 5, -10, 42])
        self.assertEqual([w.ref for w in windows], [10, 5, -10, 0])
        self.assertTrue(all(w.values[-1] == nxt.ref for w, nxt in
                            zip(windows, windows[1:])))

    def test_tampered_boundary_anchor_rejected(self) -> None:
        values = list(range(1, 25))
        path = os.path.join(self.dir, "boundary.bin")
        IsolatedEncoder(window_size=5).encode_stream(iter(values), path)
        with open(path, "rb") as handle:
            blob = bytearray(handle.read())
        offsets = frame_offsets(blob)
        # Flip the ref field (sits inside the header, bytes 18..25) of
        # window 2; its header CRC must reject the tampered anchor.
        origin, _ = offsets[2]
        blob[origin + 22] ^= 0x01
        with open(path, "wb") as handle:
            handle.write(blob)
        windows = list(IsolatedReader(path).iter_windows())
        errors = [w for w in windows if not w.ok]
        self.assertEqual(len(errors), 1)
        self.assertEqual(errors[0].expected_index, 2)

    def test_baseline_roundtrip(self) -> None:
        rng = random.Random(2)
        values = [rng.randint(-10**12, 10**12) for _ in range(3000)]
        path = self.path("base.bin")
        BaselineEncoder().encode_stream(iter(values), path)
        self.assertTrue(BaselineReader(path).verify())
        self.assertEqual(
            list(BaselineReader(path).iter_verified_values()), values
        )

    def test_baseline_detects_corruption(self) -> None:
        path = self.path("base_bad.bin")
        BaselineEncoder().encode_stream(iter(range(1000)), path)
        with open(path, "rb") as handle:
            blob = bytearray(handle.read())
        blob[20] ^= 0xFF
        with open(path, "wb") as handle:
            handle.write(blob)
        self.assertFalse(BaselineReader(path).verify())
        with self.assertRaises(ValueError):
            list(BaselineReader(path).iter_verified_values())

    def test_empty_and_single_value_streams(self) -> None:
        for values in ([], [7], [7, -9]):
            path = self.path(f"v{len(values)}.bin")
            IsolatedEncoder(window_size=4).encode_stream(iter(values), path)
            self.assertEqual(
                list(IsolatedReader(path).iter_values()), values
            )

    def test_tiny_buffer_forces_varint_slow_path(self) -> None:
        rng = random.Random(3)
        values = [rng.randint(-10**12, 10**12) for _ in range(5000)]
        path = self.path("tiny.bin")
        IsolatedEncoder(window_size=37).encode_stream(iter(values), path)
        reader = IsolatedReader(path, chunk_size=32)
        self.assertEqual(list(reader.iter_values()), values)
        stats = IsolatedReader(path, chunk_size=32).verify_all()
        self.assertEqual(stats.corrupt_windows, 0)
        self.assertEqual(stats.values, len(values))


class FaultIsolationTests(unittest.TestCase):
    WINDOW = 512
    COUNT = 20000

    def setUp(self) -> None:
        rng = random.Random(99)
        self.values = [
            rng.randint(-10**9, 10**9) for _ in range(self.COUNT)
        ]
        self._tmp = tempfile.TemporaryDirectory()
        path = os.path.join(self._tmp.name, "iso.bin")
        IsolatedEncoder(window_size=self.WINDOW).encode_stream(
            iter(self.values), path
        )
        self.path = path
        with open(path, "rb") as handle:
            self.blob = bytearray(handle.read())
        self.offsets = frame_offsets(self.blob)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _damage(self, window: int, region_offset: int) -> None:
        origin, blen = self.offsets[window]
        corrupted = bytearray(self.blob)
        target = origin + region_offset
        corrupted[target] ^= 0xA5
        with open(self.path, "wb") as handle:
            handle.write(corrupted)

    def test_body_corruption_localized_and_skipped(self) -> None:
        victim = 5
        origin, blen = self.offsets[victim]
        self._damage(victim, FRAME_PREFIX + 7)
        windows = list(IsolatedReader(self.path).iter_windows())
        errors = [w for w in windows if not w.ok]
        self.assertEqual(len(errors), 1)
        self.assertEqual(errors[0].expected_index, victim)
        got = list(IsolatedReader(self.path).iter_values())
        expected = (
            self.values[: victim * self.WINDOW]
            + self.values[(victim + 1) * self.WINDOW:]
        )
        self.assertEqual(got, expected)

    def test_magic_corruption_triggers_resync_only(self) -> None:
        victim = 8
        self._damage(victim, 0)
        windows = list(IsolatedReader(self.path).iter_windows())
        errors = [w for w in windows if not w.ok]
        self.assertEqual(len(errors), 1)
        self.assertEqual(errors[0].expected_index, victim)
        got = list(IsolatedReader(self.path).iter_values())
        expected = (
            self.values[: victim * self.WINDOW]
            + self.values[(victim + 1) * self.WINDOW:]
        )
        self.assertEqual(got, expected)

    def test_header_corruption_caught_by_header_crc(self) -> None:
        victim = 3
        self._damage(victim, 10)
        windows = list(IsolatedReader(self.path).iter_windows())
        errors = [w for w in windows if not w.ok]
        self.assertEqual(len(errors), 1)
        self.assertEqual(errors[0].expected_index, victim)

    def test_random_single_byte_campaign(self) -> None:
        rng = random.Random(2026)
        located = 0
        restored = 0
        for _ in range(40):
            victim = rng.randrange(len(self.offsets))
            origin, blen = self.offsets[victim]
            end = FRAME_PREFIX + blen + BCRC_SIZE
            corrupted = bytearray(self.blob)
            target = origin + rng.randrange(end)
            corrupted[target] ^= 1 << rng.randrange(8)
            with open(self.path, "wb") as handle:
                handle.write(corrupted)
            windows = list(IsolatedReader(self.path).iter_windows())
            errors = [w for w in windows if not w.ok]
            if len(errors) == 1 and errors[0].expected_index == victim:
                located += 1
            got = list(IsolatedReader(self.path).iter_values())
            expected = (
                self.values[: victim * self.WINDOW]
                + self.values[(victim + 1) * self.WINDOW:]
            )
            if got == expected:
                restored += 1
        self.assertEqual(located, 40)
        self.assertEqual(restored, 40)

    def test_truncated_tail_reports_one_truncation(self) -> None:
        origin, _ = self.offsets[12]
        cut = bytearray(self.blob[:origin + 5])
        with open(self.path, "wb") as handle:
            handle.write(cut)
        windows = list(IsolatedReader(self.path).iter_windows())
        errors = [w for w in windows if not w.ok]
        self.assertEqual(len(errors), 1)
        self.assertEqual(errors[0].expected_index, 12)
        self.assertEqual(sum(1 for w in windows if w.ok), 12)

    def test_recovery_works_with_tiny_buffer(self) -> None:
        victim = 6
        self._damage(victim, FRAME_PREFIX + 11)
        reader = IsolatedReader(self.path, chunk_size=64)
        windows = list(reader.iter_windows())
        errors = [w for w in windows if not w.ok]
        self.assertEqual(len(errors), 1)
        self.assertEqual(errors[0].expected_index, victim)
        got = list(IsolatedReader(self.path, chunk_size=64).iter_values())
        expected = (
            self.values[: victim * self.WINDOW]
            + self.values[(victim + 1) * self.WINDOW:]
        )
        self.assertEqual(got, expected)

    def test_multiple_damaged_windows_all_localized(self) -> None:
        victims = [2, 7, 11]
        corrupted = bytearray(self.blob)
        for victim in victims:
            origin, _ = self.offsets[victim]
            corrupted[origin + FRAME_PREFIX + 5] ^= 0x5A
        with open(self.path, "wb") as handle:
            handle.write(corrupted)
        windows = list(IsolatedReader(self.path).iter_windows())
        errors = sorted(w.expected_index for w in windows if not w.ok)
        self.assertEqual(errors, victims)
        got = list(IsolatedReader(self.path).iter_values())
        dropped = set()
        for victim in victims:
            dropped.update(
                range(victim * self.WINDOW, (victim + 1) * self.WINDOW)
            )
        expected = [
            value for idx, value in enumerate(self.values)
            if idx not in dropped
        ]
        self.assertEqual(got, expected)
        self.assertEqual(len(got), self.COUNT - len(victims) * self.WINDOW)


if __name__ == "__main__":
    unittest.main()
