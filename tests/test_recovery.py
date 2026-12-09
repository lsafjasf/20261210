"""Block boundary recovery: corrupt/reset blocks must never cause
silent mis-decoding of subsequent content."""

import io
import os
import unittest

import blockstream as bs
from blockstream.errors import CorruptBlockError, TruncatedStreamError

from .helpers import block_contents, compress_bytes, make_payload, split_blocks

BLOCK = 1024


def build(size=BLOCK * 12, seed=3):
    data = make_payload(size, seed=seed)
    blob = compress_bytes(data, block_size=BLOCK)
    return data, blob, split_blocks(blob)


def decode(blob, **kw):
    out = io.BytesIO()
    stats = bs.decompress_file(io.BytesIO(blob), out, **kw)
    return out.getvalue(), stats


class RecoveryTest(unittest.TestCase):
    def test_bit_flip_in_payload_recovers(self):
        data, blob, blocks = build()
        victim = blocks[5][1]
        mid = len(victim) // 2
        bad = bytearray(blob)
        off = sum(len(b) for _, b in blocks[:5]) + mid
        bad[off] ^= 0xFF
        out, stats = decode(bytes(bad))
        expected = b"".join(block_contents(data, BLOCK)[:5]
                            + block_contents(data, BLOCK)[6:])
        self.assertEqual(out, expected)
        self.assertTrue(stats.errors)
        self.assertGreaterEqual(stats.recoveries, 0)

    def test_block_reset_midway(self):
        """Producer restarts mid-block: partial block bytes followed by a
        fresh stream. The decoder resyncs; replayed blocks from the
        restarted stream (index lower than expected) are treated as
        stale duplicates and skipped, so the output is not duplicated."""
        data, blob, blocks = build()
        cut = sum(len(b) for _, b in blocks[:4]) + len(blocks[4][1]) // 2
        spliced = blob[:cut] + blob  # partial block 4, then full restart
        out, stats = decode(spliced)
        self.assertEqual(out, data)
        self.assertTrue(stats.errors)
        self.assertGreaterEqual(stats.recoveries, 1)

    def test_multiple_resets(self):
        data, blob, blocks = build()
        contents = block_contents(data, BLOCK)
        # Kill blocks 2, 5, 9 by truncating each to a fragment.
        parts = []
        for i, (header, raw) in enumerate(blocks):
            if i in (2, 5, 9):
                parts.append(raw[:len(raw) // 3])
            else:
                parts.append(raw)
        out, stats = decode(b"".join(parts))
        expected = b"".join(c for i, c in enumerate(contents)
                            if i not in (2, 5, 9))
        self.assertEqual(out, expected)
        self.assertGreaterEqual(len(stats.errors), 3)

    def test_garbage_between_blocks(self):
        data, blob, blocks = build()
        rng_garbage = os.urandom(500)
        at = sum(len(b) for _, b in blocks[:7])
        spliced = blob[:at] + rng_garbage + blob[at:]
        out, stats = decode(spliced)
        self.assertEqual(out, data)
        self.assertTrue(stats.errors)

    def test_truncated_stream_reports(self):
        data, blob, blocks = build()
        cut = len(blob) - len(blocks[-1][1]) // 2
        out, stats = decode(blob[:cut])
        expected = b"".join(block_contents(data, BLOCK)[:-1])
        self.assertEqual(out, expected)
        self.assertTrue(any(isinstance(e, TruncatedStreamError)
                            for e in stats.errors))

    def test_no_bytes_from_corrupt_region_leak(self):
        """Output must only ever contain verified block payloads."""
        data, blob, blocks = build()
        bad = bytearray(blob)
        off = sum(len(b) for _, b in blocks[:3]) + 20
        for i in range(30):
            bad[off + i] ^= 0xA5
        out, _ = decode(bytes(bad))
        contents = block_contents(data, BLOCK)
        self.assertEqual(out, b"".join(contents[:3] + contents[4:]))

    def test_strict_mode_raises(self):
        data, blob, blocks = build()
        bad = bytearray(blob)
        off = sum(len(b) for _, b in blocks[:2]) + 30
        bad[off] ^= 0xFF
        with self.assertRaises(CorruptBlockError):
            decode(bytes(bad), strict=True)

    def test_on_error_callback_fires(self):
        data, blob, blocks = build()
        bad = bytearray(blob)
        off = sum(len(b) for _, b in blocks[:1]) + 25
        bad[off] ^= 0xFF
        seen = []
        decode(bytes(bad), on_error=seen.append)
        self.assertTrue(seen)

    def test_recovery_with_pooled_decoder(self):
        data, blob, blocks = build()
        parts = []
        for i, (header, raw) in enumerate(blocks):
            parts.append(raw[:10] if i in (4, 8) else raw)
        out = io.BytesIO()
        stats = bs.decompress_blocks_parallel(
            io.BytesIO(b"".join(parts)), out, workers=4)
        contents = block_contents(data, BLOCK)
        self.assertEqual(out.getvalue(),
                         b"".join(c for i, c in enumerate(contents)
                                  if i not in (4, 8)))
        self.assertTrue(stats.errors)


if __name__ == "__main__":
    unittest.main()
