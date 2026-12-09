"""Mid-stream cancellation must stop decoding promptly and cleanly."""

import io
import threading
import time
import unittest

import blockstream as bs
from blockstream.errors import Cancelled
from blockstream.parallel import _OrderedBlockReader

from .helpers import compress_bytes, make_payload


class SlowSource:
    """File-like that trickles bytes so cancel can land mid-stream."""

    def __init__(self, blob, chunk=4096, delay=0.001):
        self._blob = blob
        self._chunk = chunk
        self._delay = delay
        self._pos = 0

    def read(self, n=-1):
        if self._pos >= len(self._blob):
            return b""
        time.sleep(self._delay)
        end = min(len(self._blob), self._pos + self._chunk)
        out = self._blob[self._pos:end]
        self._pos = end
        return out


class CancelTest(unittest.TestCase):
    def setUp(self):
        self.data = make_payload(2 * 1024 * 1024, seed=11, compressible=False)
        self.blob = compress_bytes(self.data, block_size=64 * 1024)

    def test_cancel_midstream(self):
        src = SlowSource(self.blob)
        out = io.BytesIO()
        dec = bs.BlockDecompressor(src, out)
        timer = threading.Timer(0.05, dec.cancel)
        timer.start()
        try:
            with self.assertRaises(Cancelled):
                dec.run()
        finally:
            timer.cancel()
        written = out.getvalue()
        self.assertEqual(self.data[:len(written)], written)
        self.assertLess(len(written), len(self.data))

    def test_cancel_before_start(self):
        out = io.BytesIO()
        dec = bs.BlockDecompressor(io.BytesIO(self.blob), out)
        dec.cancel()
        with self.assertRaises(Cancelled):
            dec.run()
        self.assertEqual(out.getvalue(), b"")

    def test_cancel_during_resync(self):
        bad = bytearray(self.blob)
        for i in range(0, len(bad), 997):
            bad[i] ^= 0xFF
        src = SlowSource(bytes(bad))
        out = io.BytesIO()
        dec = bs.BlockDecompressor(src, out)
        timer = threading.Timer(0.05, dec.cancel)
        timer.start()
        try:
            with self.assertRaises(Cancelled):
                dec.run()
        finally:
            timer.cancel()

    def test_cancel_pooled(self):
        src = SlowSource(self.blob)
        out = io.BytesIO()
        dec = _OrderedBlockReader(src, out)
        timer = threading.Timer(0.05, dec.cancel)
        timer.start()
        try:
            with self.assertRaises(Cancelled):
                dec.run_pooled(workers=2, max_in_flight=4)
        finally:
            timer.cancel()


if __name__ == "__main__":
    unittest.main()
