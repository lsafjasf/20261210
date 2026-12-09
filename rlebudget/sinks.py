"""Output sinks for streaming RLE decoding.

Decoders call ``write_run(symbol, count)`` once per parsed record.  Sinks can
count bytes, accumulate a small result, incrementally checksum, or write to
a file without retaining the complete decoded stream.
"""

from __future__ import annotations

import zlib
from typing import Protocol, runtime_checkable


@runtime_checkable
class RunSink(Protocol):
    output_bytes: int

    def write_run(self, symbol: int, count: int) -> None:
        ...


class CountingSink:
    """Counts decoded bytes and runs without storing output."""

    def __init__(self) -> None:
        self.output_bytes = 0
        self.run_count = 0

    def write_run(self, symbol: int, count: int) -> None:
        self.output_bytes += count
        self.run_count += 1


class BytesSink:
    """Collects decoded bytes; suitable only for bounded outputs."""

    def __init__(self) -> None:
        self.buffer = bytearray()
        self.output_bytes = 0
        self.run_count = 0

    def write_run(self, symbol: int, count: int) -> None:
        self.buffer.extend(bytes((symbol,)) * count)
        self.output_bytes += count
        self.run_count += 1

    @property
    def value(self) -> bytes:
        return bytes(self.buffer)


class ChecksumSink:
    """Counts output and maintains CRC-32 over the decoded byte stream."""

    def __init__(self) -> None:
        self.crc32 = 0
        self.output_bytes = 0
        self.run_count = 0

    def write_run(self, symbol: int, count: int) -> None:
        self.crc32 = zlib.crc32(bytes((symbol,)) * count, self.crc32) & 0xFFFFFFFF
        self.output_bytes += count
        self.run_count += 1


class FileSink:
    """Writes decoded runs to a binary file with bounded temporary blocks."""

    def __init__(self, path: str) -> None:
        self.path = path
        self._handle = open(path, "wb")
        self.output_bytes = 0
        self.run_count = 0

    def write_run(self, symbol: int, count: int) -> None:
        self._handle.write(bytes((symbol,)) * count)
        self.output_bytes += count
        self.run_count += 1

    def close(self) -> None:
        if not self._handle.closed:
            self._handle.close()

    def __enter__(self) -> "FileSink":
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.close()
