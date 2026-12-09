"""WAL scanner with checksum verification and frame resynchronisation."""

from __future__ import annotations

import struct
import zlib

from .format import HEADER_SIZE, MAGIC, VERSION, decode_header, record_digest
from .types import Anomaly, Frame, ScanResult, WalRecord


def _plausible_header(source: bytes, offset: int) -> bool:
    if offset < 0 or offset + HEADER_SIZE > len(source):
        return False
    if source[offset : offset + 4] != MAGIC:
        return False
    try:
        _, _, _, key_len, value_len, _, _, _ = decode_header(source, offset)
    except (ValueError, struct.error):
        return False
    return HEADER_SIZE + key_len + value_len <= len(source)


def _next_frame_offset(source: bytes, start: int, stop: int) -> int | None:
    """Find the next structurally valid frame header in ``[start, stop)``."""
    cursor = max(0, start)
    stop = min(len(source), stop)
    while cursor < stop:
        found = source.find(MAGIC, cursor, stop)
        if found < 0:
            return None
        if _plausible_header(source, found):
            return found
        cursor = found + 1
    return None


def _partial_lsn(source: bytes, offset: int) -> int:
    if offset + 16 > len(source):
        return 0
    try:
        return struct.unpack_from("<Q", source, offset + 8)[0]
    except struct.error:
        return 0


def _missing_from_range(
    observed: set[int], expected_lsn_range: tuple[int, int] | None
) -> list[int]:
    if expected_lsn_range is None or not observed:
        if len(observed) < 2:
            return []
        low = min(observed)
        high = max(observed)
    else:
        low = int(expected_lsn_range[0])
        high = int(expected_lsn_range[1])
    return [lsn for lsn in range(low, high + 1) if lsn not in observed]


def scan_wal(
    source: bytes,
    *,
    expected_lsn_range: tuple[int, int] | None = None,
    expected_lsns: set[int] | list[int] | tuple[int, ...] | None = None,
) -> ScanResult:
    """Scan raw WAL bytes, returning verified frames and exact anomalies.

    The scanner never applies unverified data.  When a damaged frame sits
    before another valid frame, it searches for the next valid header rather
    than trusting the damaged frame's declared length.
    """
    result = ScanResult()
    offset = 0
    size = len(source)

    while offset < size:
        if source[offset : offset + 4] != MAGIC:
            resumed = _next_frame_offset(source, offset + 1, size)
            if resumed is None:
                result.trailing_bytes = size - offset
                result.bytes_consumed = offset
                break
            result.anomalies.append(
                Anomaly(
                    "bad_magic",
                    0,
                    offset,
                    None,
                    "bytes before the next valid frame header",
                )
            )
            offset = resumed
            continue

        if offset + HEADER_SIZE > size:
            lsn = _partial_lsn(source, offset)
            result.anomalies.append(
                Anomaly(
                    "truncated",
                    lsn,
                    offset,
                    lsn,
                    "frame header is shorter than the declared header size",
                )
            )
            result.trailing_bytes = size - offset
            result.bytes_consumed = offset
            break

        try:
            lsn, txid, op_index, key_len, value_len, stored_crc, flags, _ = decode_header(
                source, offset
            )
        except (ValueError, struct.error):
            resumed = _next_frame_offset(source, offset + 1, size)
            if resumed is None:
                result.trailing_bytes = size - offset
                result.bytes_consumed = offset
                break
            result.anomalies.append(
                Anomaly(
                    "bad_magic",
                    _partial_lsn(source, offset),
                    offset,
                    None,
                    "invalid frame header",
                )
            )
            offset = resumed
            continue

        result.observed_lsns.add(lsn)
        declared_end = HEADER_SIZE + key_len + value_len + offset
        actual_end = min(declared_end, size)

        if declared_end > size:
            resumed = _next_frame_offset(source, offset + HEADER_SIZE, actual_end)
            if resumed is not None:
                result.anomalies.append(
                    Anomaly(
                        "truncated",
                        lsn,
                        offset,
                        lsn,
                        f"frame is {resumed - offset} bytes, header declares {declared_end - offset}",
                    )
                )
                offset = resumed
                continue
            result.anomalies.append(
                Anomaly(
                    "truncated",
                    lsn,
                    offset,
                    lsn,
                    f"frame has {size - offset} bytes, header declares {declared_end - offset}",
                )
            )
            result.trailing_bytes = size - offset
            result.bytes_consumed = offset
            break

        payload = source[offset + HEADER_SIZE : declared_end]
        computed_crc = zlib.crc32(payload) & 0xFFFFFFFF
        if computed_crc != stored_crc:
            resumed = _next_frame_offset(source, offset + HEADER_SIZE, declared_end)
            if resumed is not None:
                result.anomalies.append(
                    Anomaly(
                        "truncated",
                        lsn,
                        offset,
                        lsn,
                        f"frame is {resumed - offset} bytes, header declares {declared_end - offset}",
                    )
                )
                offset = resumed
                continue
            result.anomalies.append(
                Anomaly(
                    "crc_mismatch",
                    lsn,
                    offset,
                    lsn,
                    f"stored crc32 0x{stored_crc:08x}, computed 0x{computed_crc:08x}",
                )
            )
            offset = declared_end
            continue

        key = payload[:key_len]
        value = payload[key_len:]
        record = WalRecord(lsn, txid, op_index, key, value, flags)
        result.frames.append(
            Frame(record, offset, declared_end - offset, record_digest(record))
        )
        offset = declared_end

    result.bytes_consumed = offset
    if expected_lsns is not None:
        expected = {int(lsn) for lsn in expected_lsns}
        missing = expected - result.observed_lsns
        for lsn in sorted(missing):
            result.anomalies.append(
                Anomaly("missing", lsn, None, lsn, "expected LSN has no frame")
            )
    else:
        for lsn in _missing_from_range(result.observed_lsns, expected_lsn_range):
            result.anomalies.append(
                Anomaly("missing", lsn, None, lsn, "gap between observed LSNs")
            )
    return result
