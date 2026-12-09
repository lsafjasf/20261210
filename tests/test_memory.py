"""Peak memory must stay bounded regardless of input file length."""

import io
import tracemalloc
import unittest

import blockstream as bs

from .helpers import NullSink, compress_bytes, make_payload

BLOCK = 256 * 1024


def peak_decompress_bytes(blob, pooled=False):
    sink = NullSink()
    tracemalloc.start()
    try:
        if pooled:
            bs.decompress_blocks_parallel(io.BytesIO(blob), sink, workers=2,
                                          max_in_flight=4)
        else:
            bs.decompress_file(io.BytesIO(blob), sink)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    return peak, sink.bytes_written


class MemoryTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.small_data = make_payload(4 * 1024 * 1024, seed=31)
        cls.big_data = make_payload(64 * 1024 * 1024, seed=32)
        cls.small_blob = compress_bytes(cls.small_data, block_size=BLOCK)
        cls.big_blob = compress_bytes(cls.big_data, block_size=BLOCK)

    def test_sequential_memory_flat(self):
        peak_small, out_small = peak_decompress_bytes(self.small_blob)
        peak_big, out_big = peak_decompress_bytes(self.big_blob)
        self.assertEqual(out_small, len(self.small_data))
        self.assertEqual(out_big, len(self.big_data))
        # 16x the input must not need meaningfully more memory.
        self.assertLess(peak_big, peak_small + 8 * 1024 * 1024)

    def test_pooled_memory_flat(self):
        peak_small, _ = peak_decompress_bytes(self.small_blob, pooled=True)
        peak_big, _ = peak_decompress_bytes(self.big_blob, pooled=True)
        self.assertLess(peak_big, peak_small + 8 * 1024 * 1024)

    def test_absolute_ceiling(self):
        # With 256 KiB blocks, peak Python-side memory stays small.
        peak, _ = peak_decompress_bytes(self.big_blob)
        self.assertLess(peak, 32 * 1024 * 1024)


if __name__ == "__main__":
    unittest.main()
