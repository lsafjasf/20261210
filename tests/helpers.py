"""Shared helpers for blockstream tests."""

import io
import random

from blockstream import BlockCompressor
from blockstream.format import CRC_SIZE, HEADER_SIZE, Header


class NullSink:
    """write() target that discards everything (for memory/throughput tests)."""

    def __init__(self):
        self.bytes_written = 0

    def write(self, data):
        self.bytes_written += len(data)
        return len(data)

    def flush(self):
        pass


def make_payload(size, seed=0, compressible=True):
    rng = random.Random(seed)
    if compressible:
        unit = bytes(rng.randrange(256) for _ in range(256))
        reps = size // 256 + 1
        return (unit * reps)[:size]
    return bytes(rng.randrange(256) for _ in range(size))


def compress_bytes(data, block_size=4096, level=6):
    out = io.BytesIO()
    c = BlockCompressor(out, block_size=block_size, level=level)
    c.write(data)
    c.close()
    return out.getvalue()


def split_blocks(blob):
    """Parse a compressed blob into (header, raw_bytes) per block."""
    blocks = []
    pos = 0
    while pos < len(blob):
        header = Header.decode(blob[pos:pos + HEADER_SIZE + CRC_SIZE])
        assert header is not None, "test fixture stream is malformed"
        end = pos + HEADER_SIZE + CRC_SIZE + header.comp_len + CRC_SIZE
        blocks.append((header, blob[pos:end]))
        pos = end
    return blocks


def block_contents(data, block_size):
    """Expected per-block plaintext for data compressed with block_size."""
    return [data[i:i + block_size]
            for i in range(0, len(data), block_size)] or []
