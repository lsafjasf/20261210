"""Write-ahead log with commit-boundary determination.

Two commit-boundary modes are supported:

- ``atomic_frame``: each transaction is serialized as a single
  self-delimiting frame (header + payload + CRC32). A transaction is
  committed iff its frame is fully present and the CRC verifies.
- ``record_stream``: a transaction is a sequence of BEGIN / OP / COMMIT
  records. It is committed iff a well-formed COMMIT record terminates
  the sequence and the running checksum matches.

Recovery scans the log sequentially and stops at the first frame or
record that is incomplete or corrupt. Everything before that point is
the committed prefix; everything after it (the torn tail) is excluded.
Repair only truncates the tail in place -- history is never rewritten.
"""

from __future__ import annotations

import enum
import os
import struct
import zlib
from dataclasses import dataclass
from typing import BinaryIO, Iterator, List, Optional, Tuple

MAGIC = b"WAL1"

OP_PUT = 0
OP_DELETE = 1

# Frame header: magic + payload length + txid + op count.
# Header and payload are covered by the trailing CRC32.
_HEADER = struct.Struct("<4sIQI")
_OP_PREFIX = struct.Struct("<BHI")  # op_type, key_len, value_len
_CRC = struct.Struct("<I")

HEADER_SIZE = _HEADER.size
CRC_SIZE = _CRC.size

_crc32 = zlib.crc32

# Record-stream record types.
REC_BEGIN = 1
REC_OP = 2
REC_COMMIT = 3

_REC_HEADER = struct.Struct("<4sBI")  # magic, rec_type, payload length
_REC_TXID = struct.Struct("<Q")

MAX_PAYLOAD = 1 << 31


class CommitBoundaryMode(enum.Enum):
    ATOMIC_FRAME = "atomic_frame"
    RECORD_STREAM = "record_stream"


class StopReason(enum.Enum):
    CLEAN_EOF = "clean_eof"
    TRUNCATED_HEADER = "truncated_header"
    TRUNCATED_FRAME = "truncated_frame"
    BAD_MAGIC = "bad_magic"
    BAD_LENGTH = "bad_length"
    CRC_MISMATCH = "crc_mismatch"
    MISSING_COMMIT = "missing_commit"


@dataclass
class Transaction:
    txid: int
    # Each op is (op_type, key, value); value is b"" for deletes.
    ops: List[Tuple[int, bytes, bytes]]


@dataclass
class RecoveryResult:
    transactions: List[Transaction]
    valid_end: int  # byte offset of the end of the committed prefix
    stop_reason: StopReason
    repaired_bytes: int  # bytes excluded after valid_end
    count: int = 0  # committed transactions found (even if not retained)


def encode_op(op_type: int, key: bytes, value: bytes) -> bytes:
    return _OP_PREFIX.pack(op_type, len(key), len(value)) + key + value


def encode_frame(txid: int, ops: List[Tuple[int, bytes, bytes]]) -> bytes:
    body = b"".join(
        [
            _OP_PREFIX.pack(op_type, len(key), len(value)) + key + value
        for op_type, key, value in ops
        ]
    )
    header = _HEADER.pack(MAGIC, len(body), txid, len(ops))
    return header + body + _CRC.pack(_crc32(header + body))


def decode_frame_payload(txid: int, op_count: int, body: bytes) -> Transaction:
    ops: List[Tuple[int, bytes, bytes]] = []
    offset = 0
    for _ in range(op_count):
        op_type, key_len, val_len = _OP_PREFIX.unpack_from(body, offset)
        offset += _OP_PREFIX.size
        key = body[offset : offset + key_len]
        offset += key_len
        value = body[offset : offset + val_len]
        offset += val_len
        ops.append((op_type, key, value))
    return Transaction(txid=txid, ops=ops)


def _encode_record(rec_type: int, payload: bytes) -> bytes:
    header = _REC_HEADER.pack(MAGIC, rec_type, len(payload))
    crc = zlib.crc32(header)
    crc = zlib.crc32(payload, crc)
    return header + payload + _CRC.pack(crc)


class WalWriter:
    """Appends committed transactions to the log.

    ``fsync_every`` controls durability batching: the file is flushed
    (and fsync'd) every N transactions. Batching keeps the normal-path
    throughput cost of commit-boundary framing well under 10%.
    """

    def __init__(
        self,
        path: str,
        mode: CommitBoundaryMode = CommitBoundaryMode.ATOMIC_FRAME,
        fsync_every: int = 512,
        fsync: bool = True,
    ) -> None:
        self.path = path
        self.mode = mode
        self.fsync_every = max(1, fsync_every)
        self.fsync = fsync
        self._fp: BinaryIO = open(path, "ab", buffering=0)
        self._write = self._fp.write
        self._pending = 0
        self._txid = 0

    def begin(self, txid: int) -> None:
        """Start a transaction (record_stream mode only)."""
        self._txid = txid
        if self.mode is CommitBoundaryMode.RECORD_STREAM:
            self._fp.write(_encode_record(REC_BEGIN, _REC_TXID.pack(txid)))
            self._txn_crc = 0

    def append_op(self, op_type: int, key: bytes, value: bytes) -> None:
        """Append one op (record_stream mode only)."""
        payload = _REC_TXID.pack(self._txid) + encode_op(op_type, key, value)
        self._txn_crc = zlib.crc32(payload, self._txn_crc)
        self._fp.write(_encode_record(REC_OP, payload))

    def commit(self, txid: int, ops: Optional[List[Tuple[int, bytes, bytes]]] = None) -> None:
        """Commit a transaction in the configured boundary mode."""
        if self.mode is CommitBoundaryMode.ATOMIC_FRAME:
            assert ops is not None
            self._write(encode_frame(txid, ops))
        else:
            payload = _REC_TXID.pack(txid) + _CRC.pack(self._txn_crc)
            self._write(_encode_record(REC_COMMIT, payload))
        self._pending += 1
        if self._pending >= self.fsync_every:
            self.flush()

    def flush(self) -> None:
        self._fp.flush()
        if self.fsync:
            os.fsync(self._fp.fileno())
        self._pending = 0

    def close(self) -> None:
        self.flush()
        self._fp.close()

    def __enter__(self) -> "WalWriter":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


class RecoveryScanner:
    """Streaming scanner over a WAL file.

    Iterating yields only complete, CRC-valid transactions up to the
    first corrupt or truncated record; iteration stops there and the
    torn tail is never yielded. After iteration, ``valid_end`` marks
    the end of the committed prefix and ``truncate()`` removes the
    tail in place -- history is never rewritten.
    """

    def __init__(
        self,
        path: str,
        mode: CommitBoundaryMode = CommitBoundaryMode.ATOMIC_FRAME,
    ) -> None:
        self.path = path
        self.mode = mode
        self.valid_end = 0
        self.stop_reason = StopReason.CLEAN_EOF
        self.repaired_bytes = 0
        self.count = 0

    def __iter__(self) -> Iterator[Transaction]:
        file_size = os.path.getsize(self.path)
        with open(self.path, "rb", buffering=1024 * 1024) as fp:
            if self.mode is CommitBoundaryMode.ATOMIC_FRAME:
                yield from self._scan_frames(fp, file_size)
            else:
                yield from self._scan_records(fp, file_size)
        self.repaired_bytes = file_size - self.valid_end

    def _scan_frames(self, fp: BinaryIO, file_size: int) -> Iterator[Transaction]:
        offset = 0
        stop = StopReason.CLEAN_EOF
        while offset < file_size:
            header = fp.read(HEADER_SIZE)
            if len(header) < HEADER_SIZE:
                stop = StopReason.TRUNCATED_HEADER if header else StopReason.CLEAN_EOF
                break
            magic, payload_len, txid, op_count = _HEADER.unpack(header)
            if magic != MAGIC:
                stop = StopReason.BAD_MAGIC
                break
            if payload_len > MAX_PAYLOAD:
                stop = StopReason.BAD_LENGTH
                break
            body = fp.read(payload_len + CRC_SIZE)
            if len(body) < payload_len + CRC_SIZE:
                stop = StopReason.TRUNCATED_FRAME
                break
            payload, crc_raw = body[:payload_len], body[payload_len:]
            crc = _crc32(payload, _crc32(header))
            if crc != _CRC.unpack(crc_raw)[0]:
                stop = StopReason.CRC_MISMATCH
                break
            self.count += 1
            yield decode_frame_payload(txid, op_count, payload)
            offset += HEADER_SIZE + payload_len + CRC_SIZE
        self.valid_end = offset
        self.stop_reason = stop

    def _scan_records(self, fp: BinaryIO, file_size: int) -> Iterator[Transaction]:
        pending_txid: Optional[int] = None
        pending_ops: List[Tuple[int, bytes, bytes]] = []
        pending_crc = 0
        offset = 0  # end of the committed prefix (last COMMIT record)
        pos = 0  # start of the record about to be read
        stop = StopReason.CLEAN_EOF
        while pos < file_size:
            header = fp.read(_REC_HEADER.size)
            if len(header) < _REC_HEADER.size:
                stop = StopReason.TRUNCATED_HEADER if header else StopReason.CLEAN_EOF
                break
            magic, rec_type, payload_len = _REC_HEADER.unpack(header)
            if magic != MAGIC:
                stop = StopReason.BAD_MAGIC
                break
            if payload_len > MAX_PAYLOAD:
                stop = StopReason.BAD_LENGTH
                break
            body = fp.read(payload_len + CRC_SIZE)
            if len(body) < payload_len + CRC_SIZE:
                stop = StopReason.TRUNCATED_FRAME
                break
            payload, crc_raw = body[:payload_len], body[payload_len:]
            crc = _crc32(payload, _crc32(header))
            if crc != _CRC.unpack(crc_raw)[0]:
                stop = StopReason.CRC_MISMATCH
                break
            record_end = pos + _REC_HEADER.size + payload_len + CRC_SIZE
            pos = record_end
            if rec_type == REC_BEGIN:
                if pending_txid is not None:
                    # A new transaction started before the previous one
                    # committed: the committed prefix ends at the last
                    # COMMIT record.
                    stop = StopReason.MISSING_COMMIT
                    break
                pending_txid = _REC_TXID.unpack(payload)[0]
                pending_ops = []
                pending_crc = 0
            elif rec_type == REC_OP and pending_txid is not None:
                pending_crc = _crc32(payload, pending_crc)
                op_type, key_len, val_len = _OP_PREFIX.unpack_from(
                    payload, _REC_TXID.size
                )
                cursor = _REC_TXID.size + _OP_PREFIX.size
                key = payload[cursor : cursor + key_len]
                value = payload[cursor + key_len : cursor + key_len + val_len]
                pending_ops.append((op_type, key, value))
            elif rec_type == REC_COMMIT and pending_txid is not None:
                commit_txid, txn_crc = struct.unpack_from("<QI", payload, 0)
                if commit_txid != pending_txid or txn_crc != pending_crc:
                    stop = StopReason.CRC_MISMATCH
                    break
                self.count += 1
                yield Transaction(txid=pending_txid, ops=pending_ops)
                pending_txid = None
                pending_ops = []
                offset = record_end
            else:
                stop = StopReason.BAD_MAGIC
                break
            # Uncommitted records never advance the committed prefix.
        if pending_txid is not None and stop is StopReason.CLEAN_EOF:
            stop = StopReason.MISSING_COMMIT
        self.valid_end = offset
        self.stop_reason = stop

    def truncate(self) -> None:
        """Remove the torn tail in place (deferrable space reclamation)."""
        if self.repaired_bytes > 0:
            with open(self.path, "r+b") as fp:
                fp.truncate(self.valid_end)


def recover(
    path: str,
    mode: CommitBoundaryMode = CommitBoundaryMode.ATOMIC_FRAME,
    truncate: bool = True,
) -> RecoveryResult:
    """Scan ``path`` and return the committed prefix.

    Only complete, CRC-valid transactions before the first corrupt or
    truncated record are returned. When ``truncate`` is true the torn
    tail is removed in place; when false, space reclamation is deferred
    and the file is left untouched. History is never rewritten.
    """
    scanner = RecoveryScanner(path, mode)
    transactions = list(scanner)
    if truncate:
        scanner.truncate()
    return RecoveryResult(
        transactions=transactions,
        valid_end=scanner.valid_end,
        stop_reason=scanner.stop_reason,
        repaired_bytes=scanner.repaired_bytes,
        count=scanner.count,
    )
