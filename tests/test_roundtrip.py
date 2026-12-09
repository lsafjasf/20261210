"""Decompression consistency must be 100% for well-formed streams."""

import io
import random
import unittest

import blockstream as bs

from .helpers import compress_bytes, make_payload


class RoundTripTest(unittest.TestCase):
    def roundtrip(self, data, block_size):
        blob = compress_bytes(data, block_size=block_size)
        out = io.BytesIO()
        stats = bs.decompress_file(io.BytesIO(blob), out)
        self.assertEqual(out.getvalue(), data)
        self.assertEqual(stats.errors, [])
        self.assertEqual(stats.bytes_out, len(data))

    def test_empty(self):
        self.roundtrip(b"", 4096)

    def test_smaller_than_block(self):
        self.roundtrip(b"tiny", 4096)

    def test_exact_block_multiple(self):
        self.roundtrip(make_payload(4096 * 8, seed=1), 4096)

    def test_incompressible(self):
        self.roundtrip(make_payload(100_000, seed=2, compressible=False), 8192)

    def test_random_sizes_and_blocks(self):
        rng = random.Random(42)
        for _ in range(25):
            size = rng.randrange(0, 200_000)
            block_size = rng.choice([512, 1024, 4096, 16384])
            compressible = rng.random() < 0.5
            data = make_payload(size, seed=rng.randrange(1 << 30),
                                compressible=compressible)
            self.roundtrip(data, block_size)

    def test_large_stream(self):
        data = make_payload(8 * 1024 * 1024, seed=7)
        self.roundtrip(data, 256 * 1024)

    def test_pooled_matches_sequential(self):
        data = make_payload(2 * 1024 * 1024, seed=9)
        blob = compress_bytes(data, block_size=64 * 1024)
        out = io.BytesIO()
        bs.decompress_blocks_parallel(io.BytesIO(blob), out, workers=4)
        self.assertEqual(out.getvalue(), data)


if __name__ == "__main__":
    unittest.main()
