"""Streaming block compressor.

Writes a sequence of independently-decodable blocks. Memory use is
bounded by the block size regardless of input length.
"""

import zlib

from .format import CRC_STRUCT, FLAG_RAW, Header

DEFAULT_BLOCK_SIZE = 1024 * 1024


class BlockCompressor:
    def __init__(self, out, block_size=DEFAULT_BLOCK_SIZE, level=6):
        if block_size <= 0:
            raise ValueError("block_size must be positive")
        self._out = out
        self._block_size = block_size
        self._level = level
        self._index = 0
        self._pending = bytearray()
        self._closed = False

    def write(self, data):
        if self._closed:
            raise ValueError("compressor is closed")
        self._pending.extend(data)
        while len(self._pending) >= self._block_size:
            self._emit(bytes(self._pending[:self._block_size]))
            del self._pending[:self._block_size]
        return len(data)

    def _emit(self, chunk):
        comp = zlib.compress(chunk, self._level)
        if len(comp) >= len(chunk):
            flags = FLAG_RAW
            payload = chunk
        else:
            flags = 0
            payload = comp
        header = Header(flags, self._index, len(payload), len(chunk))
        self._out.write(header.encode())
        self._out.write(payload)
        self._out.write(CRC_STRUCT.pack(zlib.crc32(payload) & 0xFFFFFFFF))
        self._index += 1

    def flush(self):
        if self._pending:
            self._emit(bytes(self._pending))
            self._pending.clear()
        if hasattr(self._out, "flush"):
            self._out.flush()

    def close(self):
        if not self._closed:
            self.flush()
            self._closed = True

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False


def compress_file(src, dst, block_size=DEFAULT_BLOCK_SIZE, level=6,
                  copy_buffer=1024 * 1024):
    """Compress file-like ``src`` into file-like ``dst``. Returns block count."""
    compressor = BlockCompressor(dst, block_size=block_size, level=level)
    while True:
        chunk = src.read(copy_buffer)
        if not chunk:
            break
        compressor.write(chunk)
    compressor.close()
    return compressor._index
