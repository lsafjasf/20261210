"""Core byte-oriented RLE grammar and strict budgeted decoder.

Grammar (``rle-budget/1`` raw sample):

* A positive record is two bytes: ``count`` in ``1..=255`` followed by the
  repeated symbol byte.
* The terminal marker is a count byte ``0x00``.  A terminal run may contain
  several zero markers; its length is the ``terminator_length`` budget
  dimension.  The encoder emits exactly one marker.
* Long identical runs are split into multiple records, so every emitted run
  is at most 255 bytes and each sink call allocates at most 255 repeated bytes.

The decoder is O(n) in encoded bytes and never builds a decoded byte array
unless the convenience ``decode_rle`` API is used.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .budget import StreamBudget
from .errors import MalformedRleError, TruncatedRleError
from .sinks import BytesSink, CountingSink, RunSink

END_MARKER = 0x00
MAX_RECORD_COUNT = 255
DEFAULT_EXPANSION_RATIO = 128


@dataclass(frozen=True)
class DecodeStats:
    encoded_bytes: int
    decoded_bytes: int
    run_count: int
    terminator_length: int

    def to_dict(self) -> dict[str, int]:
        return {
            "encoded_bytes": self.encoded_bytes,
            "decoded_bytes": self.decoded_bytes,
            "run_count": self.run_count,
            "terminator_length": self.terminator_length,
        }


def _as_bytes(data: bytes | bytearray | memoryview) -> bytes:
    if isinstance(data, bytes):
        return data
    if isinstance(data, (bytearray, memoryview)):
        return bytes(data)
    raise TypeError("wire must be bytes-like")


def encode_rle(
    data: bytes | bytearray | memoryview,
    *,
    max_run: int = MAX_RECORD_COUNT,
    terminator_length: int = 1,
) -> bytes:
    """Encode bytes into the raw budgeted RLE grammar."""
    if not isinstance(max_run, int) or not 1 <= max_run <= MAX_RECORD_COUNT:
        raise ValueError("max_run must be an integer in [1, 255]")
    if not isinstance(terminator_length, int) or terminator_length < 1:
        raise ValueError("terminator_length must be a positive integer")
    source = _as_bytes(data)
    output = bytearray()

    if source:
        symbol = source[0]
        run_length = 1
        for value in source[1:]:
            if value == symbol and run_length < max_run:
                run_length += 1
                continue
            output.append(run_length)
            output.append(symbol)
            symbol = value
            run_length = 1
        output.append(run_length)
        output.append(symbol)

    output.extend(bytes([END_MARKER]) * terminator_length)
    return bytes(output)


def decode_rle_to_sink(
    wire: bytes | bytearray | memoryview,
    sink: RunSink,
    budget: StreamBudget | None = None,
) -> DecodeStats:
    """Decode a complete raw RLE stream into ``sink``.

    Budget checks happen before a run is delivered to the sink, so an
    over-budget stream stops at the offending record instead of expanding it.
    """
    payload = _as_bytes(wire)
    policy = budget if budget is not None else StreamBudget.strict()
    encoded_size = len(payload)
    output_ceiling = policy.output_ceiling(encoded_size)
    write_run = sink.write_run

    index = 0
    decoded_bytes = 0
    run_count = 0
    terminator_length = 0
    terminated = False

    while index < encoded_size:
        count_offset = index
        count = payload[index]
        index += 1

        if count == END_MARKER:
            terminator_start = count_offset
            terminator_length = 1
            policy.check_terminator(terminator_length, terminator_start)
            while index < encoded_size and payload[index] == END_MARKER:
                terminator_length += 1
                policy.check_terminator(terminator_length, terminator_start)
                index += 1
            if index != encoded_size:
                raise MalformedRleError(
                    "non-zero bytes follow the terminal zero run",
                    offset=index,
                )
            terminated = True
            break

        if index >= encoded_size:
            raise TruncatedRleError(
                "missing symbol byte for final run count",
                offset=count_offset,
            )
        symbol = payload[index]
        index += 1

        decoded_bytes += count
        if output_ceiling is not None and decoded_bytes > output_ceiling:
            policy.check_output(decoded_bytes, encoded_size, count_offset)
            # check_output always raises when its ceiling is crossed; keep a
            # defensive path for custom budget subclasses.
            raise RuntimeError("budget check did not raise")  # pragma: no cover

        write_run(symbol, count)
        run_count += 1

    if not terminated:
        raise TruncatedRleError(
            "stream ends without a zero terminator marker",
            offset=encoded_size,
        )

    return DecodeStats(
        encoded_bytes=encoded_size,
        decoded_bytes=decoded_bytes,
        run_count=run_count,
        terminator_length=terminator_length,
    )


def decode_rle(
    wire: bytes | bytearray | memoryview,
    budget: StreamBudget | None = None,
) -> bytes:
    """Convenience decoder that materializes and returns the decoded bytes."""
    sink = BytesSink()
    decode_rle_to_sink(wire, sink, budget)
    return sink.value


def count_decode(
    wire: bytes | bytearray | memoryview,
    budget: StreamBudget | None = None,
) -> DecodeStats:
    """Decode with a counting sink; useful for latency/memory probes."""
    return decode_rle_to_sink(wire, CountingSink(), budget)


def stream_ratio(wire: bytes | bytearray | memoryview) -> float:
    """Return the exact decoded/encoded ratio for a syntactically valid wire."""
    stats = count_decode(wire, StreamBudget.strict())
    return stats.decoded_bytes / stats.encoded_bytes if stats.encoded_bytes else 0.0


def analyze_wire(wire: bytes | bytearray | memoryview) -> dict[str, Any]:
    """Return a compact parse/budget analysis without retaining output."""
    try:
        stats = count_decode(wire, StreamBudget.strict())
    except Exception as error:  # diagnostic API reports all parse failures
        return {"ok": False, "error": getattr(error, "to_dict", lambda: {"message": str(error)})()}
    return {"ok": True, "stats": stats.to_dict(), "ratio": stats.decoded_bytes / stats.encoded_bytes}
