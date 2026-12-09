"""STB1 binary string-table container and in-memory builder.

File layout (all integers little-endian)::

    header (28 bytes, ``<4sHHQIB7s``)
      magic         4s  = b"STB1"
      version       H   = 1
      flags         H   bit 0: offset width is 8 bytes (else 4)
      data_length   Q   byte length of the string payload region
      count         I   number of strings N (N start offsets)
      offset_width  B   4 or 8
      reserved      7s  zero
    offset table    N * offset_width bytes (o[0..N-1], relative to payload)
    payload        data_length bytes (concatenated UTF-8 string bytes)

The last string's range ends at ``data_length``.  The library also works
directly on in-memory ``(payload, offsets)`` pairs without touching files.
"""

from __future__ import annotations

import array
import struct
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Sequence

from .errors import StringTableFormatError

MAGIC = b"STB1"
VERSION = 1
HEADER_STRUCT = struct.Struct("<4sHHQIB7s")
HEADER_SIZE = HEADER_STRUCT.size
FLAG_WIDTH_64 = 0x0001
WIDTH32 = 4
WIDTH64 = 8


@dataclass(frozen=True)
class LoadedTable:
    data: bytes
    offsets: array.array
    count: int
    offset_width: int
    flags: int


def _offsets_to_le_bytes(offsets: Sequence[int], width: int) -> bytes:
    """Serialize offsets as little-endian uint32/uint64."""

    if width == WIDTH32:
        arr = array.array("I")
        maximum = 0xFFFFFFFF
    elif width == WIDTH64:
        arr = array.array("Q")
        maximum = 0xFFFFFFFFFFFFFFFF
    else:
        raise StringTableFormatError(f"unsupported offset width {width}")
    values = [int(value) for value in offsets]
    if any(value < 0 or value > maximum for value in values):
        label = "uint32" if width == WIDTH32 else "uint64"
        raise StringTableFormatError("offset does not fit uint32; use width=8")
    arr.extend(values)
    if sys.byteorder != "little":
        arr.byteswap()
    return arr.tobytes()


def encode_table(
    data: bytes | bytearray | memoryview,
    offsets: Sequence[int],
    *,
    width: int = WIDTH64,
) -> bytes:
    """Serialize a payload + offset table into an STB1 blob."""

    payload = bytes(data)
    count = len(offsets)
    if count == 0:
        raise StringTableFormatError("a string table must contain at least one entry")
    data_length = len(payload)
    for value in offsets:
        if int(value) > data_length:
            raise StringTableFormatError(
                f"offset {value} exceeds payload length {data_length}; "
                "run the precheck for a structured defect report"
            )
    table_bytes = _offsets_to_le_bytes(offsets, width)
    flags = FLAG_WIDTH_64 if width == WIDTH64 else 0
    header = HEADER_STRUCT.pack(
        MAGIC, VERSION, flags, data_length, count, width, b"\x00" * 7
    )
    return header + table_bytes + payload


def decode_table(blob: bytes | bytearray | memoryview) -> LoadedTable:
    """Parse an STB1 blob; raises :class:`StringTableFormatError` on truncation."""

    raw = bytes(blob)
    if len(raw) < HEADER_SIZE:
        raise StringTableFormatError(
            f"file too short: {len(raw)} bytes < header {HEADER_SIZE}"
        )
    magic, version, flags, data_length, count, width, _reserved = HEADER_STRUCT.unpack_from(raw, 0)
    if magic != MAGIC:
        raise StringTableFormatError(f"bad magic {magic!r}, expected {MAGIC!r}")
    if version != VERSION:
        raise StringTableFormatError(f"unsupported version {version}")
    if width not in (WIDTH32, WIDTH64):
        raise StringTableFormatError(f"unsupported offset width {width}")
    expected_flag = FLAG_WIDTH_64 if width == WIDTH64 else 0
    if (flags & FLAG_WIDTH_64) != expected_flag:
        raise StringTableFormatError("flags/offset-width mismatch")
    table_size = count * width
    data_start = HEADER_SIZE + table_size
    expected_size = data_start + data_length
    if len(raw) < expected_size:
        raise StringTableFormatError(
            f"truncated STB1: have {len(raw)} bytes, need {expected_size} "
            f"(header+table {data_start}, payload {data_length})"
        )
    host_type = "Q" if width == WIDTH64 else "I"
    table = array.array(host_type)
    table.frombytes(raw[HEADER_SIZE:data_start])
    if sys.byteorder != "little":
        table.byteswap()
    offsets = array.array("Q", (int(value) for value in table))
    data = raw[data_start : data_start + data_length]
    return LoadedTable(
        data=data, offsets=offsets, count=count, offset_width=width, flags=flags
    )


def read_table_file(path: str | Path) -> LoadedTable:
    return decode_table(Path(path).read_bytes())


class StringTableBuilder:
    """Build a contiguous payload and its start-offset table.

    Usage::

        builder = StringTableBuilder()
        first = builder.add("hello")
        second = builder.add("world")
        data, offsets = builder.build()
        blob = builder.to_bytes(width=4)
    """

    def __init__(self) -> None:
        self._payload = bytearray()
        self._offsets: array.array = array.array("Q")

    def add(self, value: str | bytes) -> int:
        payload = value.encode("utf-8") if isinstance(value, str) else bytes(value)
        self._offsets.append(len(self._payload))
        self._payload.extend(payload)
        return len(self._offsets) - 1

    def add_many(self, values: Sequence[str | bytes]) -> list[int]:
        return [self.add(value) for value in values]

    @property
    def count(self) -> int:
        return len(self._offsets)

    @property
    def payload_size(self) -> int:
        return len(self._payload)

    def build(self) -> tuple[bytes, array.array]:
        """Return ``(payload_bytes, uint64 offsets)`` without serializing."""

        return bytes(self._payload), array.array("Q", self._offsets)

    def build_buffers(self) -> tuple[bytearray, array.array]:
        """Return the live payload bytearray and offset array (zero-copy).

        The returned objects are the builder's internal buffers; the caller
        owns them after the builder is dropped.  Intended for memory-scale
        scenarios where the extra ``bytes`` copy during :meth:`build` would
        inflate the process high-water mark.
        """

        return self._payload, self._offsets

    def to_bytes(self, *, width: int = WIDTH64) -> bytes:
        return encode_table(self._payload, self._offsets, width=width)

    def write(self, path: str | Path, *, width: int = WIDTH64) -> Path:
        target = Path(path)
        target.write_bytes(self.to_bytes(width=width))
        return target


def build_string_table(strings: Sequence[str | bytes]) -> tuple[bytes, array.array]:
    """Convenience: pack ``strings`` into ``(payload, offsets)``."""

    builder = StringTableBuilder()
    builder.add_many(strings)
    return builder.build()
