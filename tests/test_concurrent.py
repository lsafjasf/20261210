"""Concurrent decompression: streams must never shift each other's
block boundaries, and pooled output must equal sequential output."""

import io
import unittest

import blockstream as bs

from .helpers import compress_bytes, make_payload, split_blocks


def corrupt_middle_block(blob, block_size_blocks):
    blocks = split_blocks(blob)
    victim = len(blocks) // 2
    off = sum(len(b) for _, b in blocks[:victim]) + 30
    bad = bytearray(blob)
    bad[off] ^= 0xFF
    return bytes(bad)


class ConcurrentTest(unittest.TestCase):
    def test_decompress_many_all_valid(self):
        datas = [make_payload(300_000, seed=s) for s in range(8)]
        blobs = [compress_bytes(d, block_size=16_384) for d in datas]
        srcs = [io.BytesIO(b) for b in blobs]
        dsts = [io.BytesIO() for _ in blobs]
        stats = bs.decompress_many(list(zip(srcs, dsts)), workers=4)
        for d, dst, st in zip(datas, dsts, stats):
            self.assertEqual(dst.getvalue(), d)
            self.assertEqual(st.errors, [])

    def test_decompress_many_with_corruption_isolated(self):
        datas = [make_payload(200_000, seed=100 + s) for s in range(6)]
        blobs = [compress_bytes(d, block_size=8192) for d in datas]
        blobs[2] = corrupt_middle_block(blobs[2], None)
        blobs[4] = corrupt_middle_block(blobs[4], None)
        srcs = [io.BytesIO(b) for b in blobs]
        dsts = [io.BytesIO() for _ in blobs]
        stats = bs.decompress_many(list(zip(srcs, dsts)), workers=3)
        for i, (d, dst, st) in enumerate(zip(datas, dsts, stats)):
            if i in (2, 4):
                self.assertTrue(st.errors)
                self.assertLess(len(dst.getvalue()), len(d))
                self.assertTrue(d.startswith(dst.getvalue()[:1000]))
            else:
                self.assertEqual(dst.getvalue(), d)
                self.assertEqual(st.errors, [])

    def test_pooled_matches_sequential_on_valid(self):
        data = make_payload(1024 * 1024, seed=21)
        blob = compress_bytes(data, block_size=32 * 1024)
        seq = io.BytesIO()
        bs.decompress_file(io.BytesIO(blob), seq)
        par = io.BytesIO()
        bs.decompress_blocks_parallel(io.BytesIO(blob), par, workers=4)
        self.assertEqual(seq.getvalue(), par.getvalue())
        self.assertEqual(par.getvalue(), data)

    def test_pooled_matches_sequential_on_corrupt(self):
        data = make_payload(512 * 1024, seed=22)
        blob = corrupt_middle_block(compress_bytes(data, block_size=8192),
                                    None)
        seq = io.BytesIO()
        seq_stats = bs.decompress_file(io.BytesIO(blob), seq)
        par = io.BytesIO()
        par_stats = bs.decompress_blocks_parallel(io.BytesIO(blob), par,
                                                  workers=4)
        self.assertEqual(seq.getvalue(), par.getvalue())
        self.assertEqual(seq_stats.blocks_ok, par_stats.blocks_ok)
        self.assertTrue(par_stats.errors)

    def test_pooled_with_multiple_resets(self):
        data = make_payload(256 * 1024, seed=23)
        blob = compress_bytes(data, block_size=8192)
        blocks = split_blocks(blob)
        parts = [raw[:12] if i in (3, 11, 20) else raw
                 for i, (_, raw) in enumerate(blocks)]
        damaged = b"".join(parts)
        seq = io.BytesIO()
        bs.decompress_file(io.BytesIO(damaged), seq)
        par = io.BytesIO()
        bs.decompress_blocks_parallel(io.BytesIO(damaged), par, workers=4)
        self.assertEqual(seq.getvalue(), par.getvalue())


if __name__ == "__main__":
    unittest.main()
