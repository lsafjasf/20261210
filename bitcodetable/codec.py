"""MSB-first payload encoding/decoding and checksummed frame handling."""

from __future__ import annotations

import struct
import zlib
from dataclasses import dataclass
from typing import Any, Iterable, Iterator, Sequence

from .errors import (
    BitstreamError,
    DiagnosticCode,
    DiagnosticLocation,
)
from .table import CodeTable


MAGIC = b"BCT1"
VERSION = 1
HEADER_STRUCT = struct.Struct("<4sBBHII")
HEADER_SIZE = HEADER_STRUCT.size  # 16 bytes before the header CRC
HEADER_CRC_SIZE = 4
HEADER_LEN = HEADER_SIZE + HEADER_CRC_SIZE
FLAG_PAYLOAD_CRC = 0x01


@dataclass(frozen=True)
class FrameHeader:
    magic: bytes
    version: int
    flags: int
    header_len: int
    symbol_count: int
    payload_len: int
    header_crc: int
    payload_offset: int
    payload_crc_offset: int

    @property
    def has_payload_crc(self) -> bool:
        return bool(self.flags & FLAG_PAYLOAD_CRC)


def crc32(data: bytes) -> int:
    return zlib.crc32(data) & 0xFFFFFFFF


def _header_bytes(
    version: int,
    flags: int,
    header_len: int,
    symbol_count: int,
    payload_len: int,
) -> bytes:
    return HEADER_STRUCT.pack(
        MAGIC, version, flags, header_len, symbol_count, payload_len
    )


def build_header(symbol_count: int, payload_len: int, *, flags: int = FLAG_PAYLOAD_CRC) -> bytes:
    body = _header_bytes(VERSION, flags, HEADER_LEN, symbol_count, payload_len)
    return body + struct.pack("<I", crc32(body))


def parse_header(data: bytes) -> FrameHeader:
    if len(data) < 4:
        raise BitstreamError(
            DiagnosticCode.BAD_FRAME_MAGIC,
            "frame is too short to contain a magic value",
            stop=DiagnosticLocation(bit_offset=0),
            details={"actual": bytes(data), "expected": MAGIC},
        )
    magic = bytes(data[:4])
    if magic != MAGIC:
        raise BitstreamError(
            DiagnosticCode.BAD_FRAME_MAGIC,
            f"bad frame magic {magic!r}; expected {MAGIC!r}",
            stop=DiagnosticLocation(bit_offset=0, code=magic.hex()),
            details={"actual": magic, "expected": MAGIC},
        )
    if len(data) < HEADER_LEN:
        raise BitstreamError(
            DiagnosticCode.TRUNCATED_FRAME,
            "frame ends before the header CRC",
            stop=DiagnosticLocation(bit_offset=len(data) * 8),
            details={"required_header_bytes": HEADER_LEN, "actual_header_bytes": len(data)},
        )
    raw_magic, version, flags, header_len, symbol_count, payload_len = HEADER_STRUCT.unpack_from(data)
    stored_crc = struct.unpack_from("<I", data, HEADER_SIZE)[0]
    body = bytes(data[:HEADER_SIZE])
    actual_crc = crc32(body)
    if stored_crc != actual_crc:
        raise BitstreamError(
            DiagnosticCode.FRAME_HEADER_CRC_MISMATCH,
            f"frame header CRC mismatch: stored 0x{stored_crc:08x}, computed 0x{actual_crc:08x}",
            stop=DiagnosticLocation(bit_offset=HEADER_SIZE * 8),
            details={
                "stored_crc": stored_crc,
                "computed_crc": actual_crc,
                "header_crc_offset": HEADER_SIZE,
            },
        )
    if version != VERSION or header_len < HEADER_LEN:
        raise BitstreamError(
            DiagnosticCode.INVALID_BITSTREAM,
            f"unsupported frame version/header length: {version}/{header_len}",
            stop=DiagnosticLocation(bit_offset=4 * 8),
        )
    payload_offset = header_len
    payload_end = payload_offset + payload_len
    payload_crc_offset = payload_end if flags & FLAG_PAYLOAD_CRC else -1
    return FrameHeader(
        magic=raw_magic,
        version=version,
        flags=flags,
        header_len=header_len,
        symbol_count=symbol_count,
        payload_len=payload_len,
        header_crc=stored_crc,
        payload_offset=payload_offset,
        payload_crc_offset=payload_crc_offset,
    )


def _bytes_symbols(table: CodeTable) -> bool:
    return all(
        isinstance(symbol, int) and not isinstance(symbol, bool) and 0 <= symbol <= 255
        for symbol, _ in table.entries
    )


def _truncated(bit_pos: int, start: int, partial: str) -> BitstreamError:
    return BitstreamError(
        DiagnosticCode.TRUNCATED_CODE,
        f"payload ends while decoding codeword at bit {start}",
        stop=DiagnosticLocation(bit_offset=bit_pos, path=partial),
        details={"codeword_start": start, "partial_path": partial},
    )


def iter_decode_payload(
    table: CodeTable,
    payload: bytes,
    *,
    symbol_count: int | None = None,
    chunk_size: int = 8192,
) -> Iterator[bytes | list[Any]]:
    """Decode a payload into chunked symbols without retaining all output."""

    data = payload if isinstance(payload, (bytes, bytearray, memoryview)) else bytes(payload)
    data_len = len(data)
    limit_bits = data_len * 8
    total = symbol_count
    bytes_out = _bytes_symbols(table)

    if total is not None and total < 0:
        raise ValueError("symbol_count must be non-negative")

    if total is None and table.is_fixed_length and table._identity8:
        total = data_len
    if (
        table._fixed
        and table._identity8
        and table._max_len == 8
        and total is not None
        and total <= data_len
    ):
        yield data if total == data_len else data[:total]
        return

    if total is not None and total * table._min_len > limit_bits:
        start = (limit_bits // table._min_len) * table._min_len
        raise _truncated(limit_bits, start, "")

    if (
        table._fixed
        and table._fixed_lookup is not None
        and table._max_len == 8
        and total is not None
        and total <= data_len
    ):
        lookup = table._fixed_lookup
        chunks = []
        produced = 0
        for byte in data[:total]:
            symbol = lookup.get(byte)
            if symbol is None:
                raise BitstreamError(
                    DiagnosticCode.INVALID_BITSTREAM,
                    f"no codeword for payload byte 0x{byte:02x}",
                    stop=DiagnosticLocation(bit_offset=produced * 8),
                )
            chunks.append(symbol)
            produced += 1
            if len(chunks) >= chunk_size:
                yield bytes(chunks) if bytes_out else chunks
                chunks = []
        if chunks:
            yield bytes(chunks) if bytes_out else chunks
        return

    trie0 = table._trie0
    trie1 = table._trie1
    trie_terminal = table._trie_terminal
    trie_symbol = table._trie_symbol
    bit_pos = 0
    produced = 0
    chunks: list[Any] = []
    while total is None or produced < total:
        if bit_pos >= limit_bits:
            if total is None:
                break
            raise _truncated(bit_pos, bit_pos, "")
        node = 0
        start = bit_pos
        path_parts: list[str] = []
        while trie_terminal[node] is None:
            if bit_pos >= limit_bits:
                raise _truncated(bit_pos, start, "".join(path_parts))
            byte = data[bit_pos >> 3]
            bit = (byte >> (7 - (bit_pos & 7))) & 1
            bit_pos += 1
            path_parts.append("1" if bit else "0")
            node = trie1[node] if bit else trie0[node]
            if node < 0:
                raise BitstreamError(
                    DiagnosticCode.INVALID_BITSTREAM,
                    f"no codeword on path {''.join(path_parts)!r}",
                    stop=DiagnosticLocation(
                        bit_offset=bit_pos - 1,
                        path="".join(path_parts[:-1]),
                    ),
                )
        symbol = trie_symbol[node]
        chunks.append(symbol)
        produced += 1
        if len(chunks) >= chunk_size:
            yield bytes(chunks) if bytes_out else chunks
            chunks = []
    if chunks:
        yield bytes(chunks) if bytes_out else chunks


def decode_payload(
    table: CodeTable,
    payload: bytes,
    *,
    symbol_count: int | None = None,
    as_bytes: bool = True,
) -> bytes | list[Any]:
    chunks = list(iter_decode_payload(table, payload, symbol_count=symbol_count))
    if not chunks:
        return b"" if as_bytes else []
    if isinstance(chunks[0], (bytes, bytearray, memoryview)):
        return b"".join(bytes(chunk) for chunk in chunks)
    result: list[Any] = []
    for chunk in chunks:
        result.extend(chunk)
    return result


def _encode_payload_and_count(table: CodeTable, symbols: Any) -> tuple[bytes, int]:
    if isinstance(symbols, (bytes, bytearray, memoryview)):
        raw = bytes(symbols)
        if table._fixed and table._identity8:
            return raw, len(raw)
        sequence: Iterable[Any] = raw
        known_count = len(raw)
    else:
        try:
            known_count = len(symbols)
        except TypeError:
            known_count = None
        sequence = symbols

    if table.is_fixed_length and table._identity8 and known_count is not None:
        out = bytearray(known_count)
        for index, symbol in enumerate(sequence):
            if not isinstance(symbol, int) or not 0 <= symbol <= 255:
                raise ValueError(f"symbol is not a byte value: {symbol!r}")
            out[index] = symbol
        if len(out) != known_count:
            raise ValueError("symbol sequence length changed during encoding")
        return bytes(out), known_count

    values = table._encode_values
    accumulator = 0
    available = 0
    out = bytearray()
    count = 0
    for symbol in sequence:
        try:
            value, width = values[symbol]
        except (KeyError, TypeError) as exc:
            raise ValueError(f"symbol is not present in the table: {symbol!r}") from exc
        accumulator = (accumulator << width) | value
        available += width
        while available >= 8:
            available -= 8
            out.append((accumulator >> available) & 0xFF)
        if available:
            accumulator &= (1 << available) - 1
        else:
            accumulator = 0
        count += 1
    if available:
        out.append((accumulator << (8 - available)) & 0xFF)
    return bytes(out), count


def encode_symbols(table: CodeTable, symbols: Any) -> bytes:
    payload, _ = _encode_payload_and_count(table, symbols)
    return payload


def encode_frame(
    table: CodeTable,
    symbols: Any,
    *,
    payload_crc: bool = True,
) -> bytes:
    payload, count = _encode_payload_and_count(table, symbols)
    flags = FLAG_PAYLOAD_CRC if payload_crc else 0
    header = build_header(count, len(payload), flags=flags)
    if payload_crc:
        return header + payload + struct.pack("<I", crc32(payload))
    return header + payload


def _validated_payload(
    frame: bytes,
    *,
    verify_crc: bool = True,
) -> tuple[FrameHeader, bytes]:
    header = parse_header(frame)
    payload_end = header.payload_offset + header.payload_len
    if payload_end > len(frame):
        raise BitstreamError(
            DiagnosticCode.TRUNCATED_FRAME,
            "frame ends before the declared payload length",
            stop=DiagnosticLocation(bit_offset=len(frame) * 8),
            details={
                "payload_end": payload_end,
                "actual_end": len(frame),
            },
        )
    payload = memoryview(frame)[header.payload_offset:payload_end]
    if header.has_payload_crc:
        if payload_end + HEADER_CRC_SIZE > len(frame):
            raise BitstreamError(
                DiagnosticCode.TRUNCATED_FRAME,
                "frame ends before the payload CRC",
                stop=DiagnosticLocation(bit_offset=len(frame) * 8),
                details={"payload_crc_offset": payload_end},
            )
        stored_crc = struct.unpack_from("<I", frame, payload_end)[0]
        actual_crc = crc32(payload)
        if verify_crc and stored_crc != actual_crc:
            raise BitstreamError(
                DiagnosticCode.PAYLOAD_CRC_MISMATCH,
                f"payload CRC mismatch: stored 0x{stored_crc:08x}, computed 0x{actual_crc:08x}",
                stop=DiagnosticLocation(bit_offset=payload_end * 8),
                details={
                    "stored_crc": stored_crc,
                    "computed_crc": actual_crc,
                    "payload_crc_offset": payload_end,
                },
            )
    return header, payload


def iter_decode_frame(
    frame: bytes,
    table: CodeTable,
    *,
    verify_crc: bool = True,
) -> Iterator[bytes | list[Any]]:
    header, payload = _validated_payload(frame, verify_crc=verify_crc)
    yield from iter_decode_payload(
        table, payload, symbol_count=header.symbol_count
    )


def decode_frame(
    frame: bytes,
    table: CodeTable,
    *,
    as_bytes: bool = True,
    verify_crc: bool = True,
) -> bytes | list[Any]:
    header, payload = _validated_payload(frame, verify_crc=verify_crc)
    return decode_payload(
        table,
        payload,
        symbol_count=header.symbol_count,
        as_bytes=as_bytes,
    )


decode = decode_frame
decode_bitstream = decode_frame
encode = encode_frame


__all__ = [
    "MAGIC",
    "VERSION",
    "HEADER_LEN",
    "FrameHeader",
    "build_header",
    "parse_header",
    "crc32",
    "encode_symbols",
    "encode_frame",
    "iter_decode_payload",
    "decode_payload",
    "decode_frame",
    "iter_decode_frame",
    "decode",
    "decode_bitstream",
    "encode",
]
