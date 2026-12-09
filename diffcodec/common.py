"""Shared primitives for the differential encoding readers.

The whole stack is streaming: values are produced/consumed through
generators so that decoding a multi-million sample stream never needs to
hold more than one reference window in memory.
"""

from __future__ import annotations

import os


class UnexpectedEOF(EOFError):
    """Raised when a frame needs bytes beyond the end of the stream."""


class BufferedReader:
    """File-like reader with an internal buffer and an absolute position.

    ``seek`` is constrained to positions inside the already buffered window
    (small backwards jumps used while rescanning), avoiding random disk I/O.
    """

    __slots__ = ("_file", "_buf", "_pos", "_end", "_chunk")

    def __init__(self, fileobj, chunk_size: int = 1 << 16) -> None:
        self._file = fileobj
        self._buf = b""
        self._pos = 0
        self._end = 0
        self._chunk = chunk_size

    @property
    def pos(self) -> int:
        return self._pos

    def read(self, size: int) -> bytes:
        if size <= 0:
            return b""
        out = bytearray()
        while len(out) < size:
            if self._pos >= self._end:
                self._fill()
                if self._pos >= self._end:
                    break
            offset = self._pos - (self._end - len(self._buf))
            take = min(size - len(out), len(self._buf) - offset)
            out.extend(self._buf[offset:offset + take])
            self._pos += take
        return bytes(out)

    def read_exact(self, size: int) -> bytes:
        data = self.read(size)
        if len(data) != size:
            raise UnexpectedEOF(
                f"needed {size} bytes at {self._pos - len(data)}, got {len(data)}"
            )
        return data

    def peek(self, size: int) -> bytes:
        """Return up to ``size`` bytes without advancing the position."""
        if self._pos >= self._end:
            self._fill()
        offset = self._pos - (self._end - len(self._buf))
        return self._buf[offset:offset + size]

    def read_byte(self) -> int:
        """Read one byte, refilling the buffer in bulk.

        Hot path for varint decoding: avoids a 1-byte slice allocation per
        encoded byte.
        """
        if self._pos >= self._end:
            self._fill()
            if self._pos >= self._end:
                return -1
        offset = self._pos - (self._end - len(self._buf))
        byte = self._buf[offset]
        self._pos += 1
        return byte

    def seek(self, pos: int) -> None:
        start = self._end - len(self._buf)
        if not start <= pos <= self._end:
            raise ValueError(
                f"seek {pos} outside buffered range [{start}, {self._end}]"
            )
        self._pos = pos

    def hard_seek(self, pos: int) -> None:
        """Seek to an arbitrary offset, discarding the buffer.

        Only used by the error-recovery resync path, never on the hot path.
        """
        self._file.seek(pos)
        self._buf = b""
        self._end = pos
        self._pos = pos

    def _fill(self) -> None:
        data = self._file.read(self._chunk)
        self._buf = data
        self._end += len(data)


def write_varint(value: int) -> bytes:
    """Encode a non-negative integer as an unsigned LEB128 varint."""
    if value < 0:
        raise ValueError("varint requires a non-negative integer")
    out = bytearray()
    while value >= 0x80:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def zigzag_encode(value: int) -> int:
    return (value << 1) ^ (value >> 63)


def zigzag_decode(value: int) -> int:
    return (value >> 1) ^ -(value & 1)


def file_size(path: str) -> int:
    return os.stat(path).st_size
