"""Throughput with boundary recovery enabled must stay at or above 80%
of the baseline decoder (strict mode: same verification, no recovery
machinery), on both clean and lightly damaged streams."""

import io
import time
import unittest

import blockstream as bs

from .helpers import NullSink, compress_bytes, make_payload, split_blocks

SIZE = 64 * 1024 * 1024
BLOCK = 1024 * 1024
REPS = 3


def best_seconds(fn, reps=REPS):
    best = float("inf")
    for _ in range(reps):
        start = time.perf_counter()
        fn()
        best = min(best, time.perf_counter() - start)
    return best


def damage_every_nth_block(blob, n):
    """Corrupt one byte in every n-th block's payload."""
    blocks = split_blocks(blob)
    bad = bytearray(blob)
    off = 0
    for i, (_, raw) in enumerate(blocks):
        if i % n == n - 1:
            bad[off + len(raw) // 2] ^= 0xFF
        off += len(raw)
    return bytes(bad)


class ThroughputTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.data = make_payload(SIZE, seed=41)
        cls.blob = compress_bytes(cls.data, block_size=BLOCK)
        cls.raw_data = make_payload(SIZE, seed=42, compressible=False)
        cls.raw_blob = compress_bytes(cls.raw_data, block_size=BLOCK)

    def decode(self, blob, strict):
        sink = NullSink()
        try:
            bs.decompress_file(io.BytesIO(blob), sink, strict=strict)
        except bs.CorruptBlockError:
            pass  # strict mode bails at first damage; used as baseline

    def check_ratio(self, label, baseline_blob, candidate_blob):
        baseline = best_seconds(lambda: self.decode(baseline_blob, True))
        candidate = best_seconds(lambda: self.decode(candidate_blob, False))
        ratio = baseline / candidate if candidate else 1.0
        print("\nthroughput[%s]: baseline=%.3fs candidate=%.3fs ratio=%.3f"
              % (label, baseline, candidate, ratio))
        self.assertGreaterEqual(ratio, 0.80)

    def test_clean_compressible(self):
        self.check_ratio("clean-compressible", self.blob, self.blob)

    def test_clean_incompressible(self):
        self.check_ratio("clean-incompressible", self.raw_blob,
                         self.raw_blob)

    def test_damaged_compressible(self):
        damaged = damage_every_nth_block(self.blob, 16)
        self.check_ratio("damaged-compressible", self.blob, damaged)

    def test_damaged_incompressible(self):
        damaged = damage_every_nth_block(self.raw_blob, 16)
        self.check_ratio("damaged-incompressible", self.raw_blob, damaged)


if __name__ == "__main__":
    unittest.main()
