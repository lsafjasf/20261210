"""Chunked and file-oriented RLE decoding.

The incremental decoder keeps at most one incomplete record byte in its
internal buffer.  It is therefore safe to feed a network/TCP-style byte
stream in arbitrary chunk sizes without materializing either input or output.
"""

from __future__ import annotations

import os
from collections.abc import Iterable

from .budget import StreamBudget
from .core import DecodeStats
from .errors import MalformedRleError, TruncatedRleError
from .sinks import CountingSink, RunSink

DEFAULT_CHUNK_SIZE = 1024 * 1024


class RleStreamDecoder:
    """Stateful decoder for an arbitrary sequence of byte chunks."""

    def __init__(
        self,
        budget: StreamBudget | None = None,
        sink: RunSink | None = None,
        compressed_size: int | None = None,
    ) -> None:
        self.budget = budget if budget is not None else StreamBudget.strict()
        self.sink: RunSink = sink if sink is not None else CountingSink()
        self.compressed_size = compressed_size
        self._buffer = bytearray()
        self._phase = "records"
        self._consumed = 0
        self._bytes_fed = 0
        self._decoded_bytes = 0
        self._run_count = 0
        self._terminator_length = 0
        self._terminator_offset: int | None = None
        self._finished = False
        self._output_ceiling = self.budget.output_ceiling(compressed_size)
        self._write_run = self.sink.write_run

    @property
    def output_bytes(self) -> int:
        return self._decoded_bytes

    def feed(self, chunk: bytes | bytearray | memoryview) -> "RleStreamDecoder":
        if self._finished:
            raise RuntimeError("decoder has already finished")
        if not isinstance(chunk, (bytes, bytearray, memoryview)):
            raise TypeError("chunk must be bytes-like")
        self._bytes_fed += len(chunk)
        self._buffer.extend(chunk)
        self._process()
        return self

    def _process(self) -> None:
        while self._buffer:
            if self._phase == "records":
                count = self._buffer[0]
                if count == 0:
                    self._phase = "terminator"
                    self._terminator_offset = self._consumed
                    continue
                if len(self._buffer) < 2:
                    return
                symbol = self._buffer[1]
                next_decoded = self._decoded_bytes + count
                if self._output_ceiling is not None and next_decoded > self._output_ceiling:
                    self.budget.check_output(next_decoded, self.compressed_size, self._consumed)
                    raise RuntimeError("budget check did not raise")  # pragma: no cover

                self._write_run(symbol, count)
                self._decoded_bytes = next_decoded
                self._run_count += 1
                del self._buffer[:2]
                self._consumed += 2
            else:
                marker_offset = self._consumed
                marker = self._buffer[0]
                if marker != 0:
                    raise MalformedRleError(
                        "non-zero bytes follow the terminal zero run",
                        offset=marker_offset,
                    )
                self._terminator_length += 1
                del self._buffer[0]
                self._consumed += 1
                self.budget.check_terminator(self._terminator_length, self._terminator_offset or 0)

    def finish(self) -> DecodeStats:
        if self._finished:
            return self._stats()
        if self._phase != "terminator":
            pending_offset = self._bytes_fed - len(self._buffer)
            if self._buffer and self._buffer[0] != 0:
                raise TruncatedRleError(
                    "missing symbol byte for final run count",
                    offset=pending_offset,
                )
            raise TruncatedRleError(
                "stream ends without a zero terminator marker",
                offset=self._bytes_fed,
            )
        self._finished = True
        return self._stats()

    def _stats(self) -> DecodeStats:
        return DecodeStats(
            encoded_bytes=self._bytes_fed,
            decoded_bytes=self._decoded_bytes,
            run_count=self._run_count,
            terminator_length=self._terminator_length,
        )


def decode_chunks(
    chunks: Iterable[bytes | bytearray | memoryview],
    budget: StreamBudget | None = None,
    sink: RunSink | None = None,
    compressed_size: int | None = None,
) -> DecodeStats:
    """Decode an iterable of chunks with one shared per-stream budget."""
    decoder = RleStreamDecoder(budget=budget, sink=sink, compressed_size=compressed_size)
    for chunk in chunks:
        decoder.feed(chunk)
    return decoder.finish()


def decode_file(
    path: str | os.PathLike[str],
    budget: StreamBudget | None = None,
    sink: RunSink | None = None,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> DecodeStats:
    """Decode a file using bounded read chunks and its known file size."""
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    compressed_size = os.path.getsize(path)
    decoder = RleStreamDecoder(
        budget=budget,
        sink=sink,
        compressed_size=compressed_size,
    )
    with open(path, "rb") as handle:
        while True:
            chunk = handle.read(chunk_size)
            if not chunk:
                break
            decoder.feed(chunk)
    return decoder.finish()
