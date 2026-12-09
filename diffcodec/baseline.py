"""Baseline differential encoding: one single delta chain per stream.

Frame layout (all integers little endian)::

    MAGIC  b"DBL1"                 4 bytes
    base   signed 64-bit first     8 bytes
    body   zig-zag varint deltas   variable
    crc32  over MAGIC..body        4 bytes

There is no internal framing, so any corruption can desynchronise the whole
chain.  The isolated reference-region reader in ``isolated.py`` removes that
weakness; this module only exists as the performance/overhead reference.
"""

from __future__ import annotations

import struct
import zlib
from collections.abc import Iterable, Iterator

from .common import (
    BufferedReader,
    UnexpectedEOF,
    file_size,
    write_varint,
    zigzag_decode,
    zigzag_encode,
)

MAGIC = b"DBL1"
INT64_MIN = -(1 << 63)
INT64_MAX = (1 << 63) - 1


def _check_value(value: int) -> None:
    if not INT64_MIN <= value <= INT64_MAX:
        raise OverflowError(f"value {value} outside signed 64-bit range")


class BaselineEncoder:
    """Writes a single-chain delta stream."""

    def encode_stream(self, values: Iterable[int], path: str) -> int:
        previous = None
        crc = 0
        with open(path, "wb") as handle:
            for value in values:
                _check_value(value)
                if previous is None:
                    header = MAGIC + struct.pack("<q", value)
                    handle.write(header)
                    crc = zlib.crc32(header)
                else:
                    chunk = write_varint(zigzag_encode(value - previous))
                    handle.write(chunk)
                    crc = zlib.crc32(chunk, crc)
                previous = value
            if previous is None:
                header = MAGIC
                handle.write(header)
                crc = zlib.crc32(header)
            handle.write(struct.pack("<I", crc))
        return file_size(path)


class BaselineReader:
    """Streams values back from a baseline frame, checking the trailer CRC."""

    def __init__(self, path: str, chunk_size: int = 1 << 16) -> None:
        self._path = path
        self._chunk_size = chunk_size

    def _open(self) -> tuple[BufferedReader, int]:
        handle = open(self._path, "rb")
        reader = BufferedReader(handle, self._chunk_size)
        return reader, file_size(self._path)

    def verify(self) -> bool:
        """Return True only when magic and the overall CRC both match."""
        reader, size = self._open()
        try:
            if size < 8 or reader.read_exact(4) != MAGIC:
                return False
            crc = zlib.crc32(MAGIC)
            reader.seek(4)
            remaining = size - 8
            while remaining > 0:
                take = min(remaining, self._chunk_size)
                chunk = reader.read_exact(take)
                crc = zlib.crc32(chunk, crc)
                remaining -= take
            stored = struct.unpack("<I", reader.read_exact(4))[0]
            return stored == crc
        except (UnexpectedEOF, OSError):
            return False
        finally:
            reader._file.close()

    def iter_verified_values(self) -> Iterator[int]:
        """Yield values only when the full-frame checksum is valid."""
        if not self.verify():
            raise ValueError("baseline frame failed verification")
        reader, size = self._open()
        try:
            reader.read_exact(4)  # magic
            current = struct.unpack("<q", reader.read_exact(8))[0]
            yield current
            limit = size - 4
            while reader.pos < limit:
                delta = self._read_one_varint(reader, limit)
                current += zigzag_decode(delta)
                yield current
        finally:
            reader._file.close()

    @staticmethod
    def _read_one_varint(reader: BufferedReader, limit: int) -> int:
        shift = 0
        result = 0
        while True:
            if reader.pos >= limit:
                raise ValueError("delta chain crossed CRC boundary")
            chunk = reader.read(1)
            if not chunk:
                raise UnexpectedEOF("truncated delta chain")
            byte = chunk[0]
            result |= (byte & 0x7F) << shift
            if not byte & 0x80:
                return result
            shift += 7
            if shift > 63:
                raise ValueError("varint too long")
