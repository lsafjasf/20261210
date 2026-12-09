"""Crash recovery and deterministic LSN replay."""

from __future__ import annotations
import hashlib
import re
import time
import zlib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .frame import (
    FRAME_BATCH,
    FRAME_SEGMENT_HEADER,
    HEADER_SIZE,
    MAX_PAYLOAD_LEN,
    CRC_SIZE,
    Frame,
    decode_batch_payload,
    decode_header,
)
from .storage import OsStorage, Storage

SEGMENT_NAME_RE = re.compile(r"^seg-(\d+)\.wal$")

CLEAN_EOF = "clean_eof"
TRUNCATED_HEADER = "truncated_header"
TRUNCATED_FRAME = "truncated_frame"
BAD_MAGIC = "bad_magic"
BAD_VERSION = "bad_version"
BAD_LENGTH = "bad_length"
CRC_MISMATCH = "crc_mismatch"
BAD_BATCH_PAYLOAD = "bad_batch_payload"
LSN_GAP = "lsn_gap"
DUPLICATE_LSN = "duplicate_lsn"
CONFLICTING_LSN = "conflicting_lsn"


def segment_name(segment_id: int) -> str:
    return f"seg-{int(segment_id):012d}.wal"


def segment_id_from_name(name: str) -> int | None:
    match = SEGMENT_NAME_RE.match(name)
    return int(match.group(1)) if match else None


def _read_exact(file_obj: Any, size: int) -> bytes:
    chunks: list[bytes] = []
    remaining = size
    while remaining > 0:
        chunk = file_obj.read(remaining)
        if not chunk:
            break
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


@dataclass(frozen=True)
class RecoveredRecord:
    lsn: int
    batch_id: int
    sequence_in_batch: int
    payload: bytes
    segment_id: int
    frame_offset: int
    frame_size: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "lsn": self.lsn,
            "batch_id": self.batch_id,
            "sequence_in_batch": self.sequence_in_batch,
            "payload_sha256": hashlib.sha256(self.payload).hexdigest(),
            "payload_bytes": len(self.payload),
            "segment_id": self.segment_id,
            "frame_offset": self.frame_offset,
            "frame_size": self.frame_size,
        }


@dataclass(frozen=True)
class RecoveredBatch:
    batch_id: int
    base_lsn: int
    last_lsn: int
    record_count: int
    segment_id: int
    frame_offset: int
    frame_size: int

    @property
    def boundary(self) -> dict[str, int]:
        return {
            "batch_id": self.batch_id,
            "base_lsn": self.base_lsn,
            "last_lsn": self.last_lsn,
            "record_count": self.record_count,
            "segment_id": self.segment_id,
            "frame_offset": self.frame_offset,
            "frame_end": self.frame_offset + self.frame_size,
            "frame_size": self.frame_size,
        }


@dataclass
class Anomaly:
    kind: str
    name: str
    segment_id: int | None
    offset: int
    message: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "name": self.name,
            "segment_id": self.segment_id,
            "offset": self.offset,
            "message": self.message,
        }


@dataclass
class SegmentScan:
    name: str
    segment_id: int
    valid_end: int = 0
    consumed_bytes: int = 0
    stop_reason: str = CLEAN_EOF
    frames: list[tuple[int, Any]] = field(default_factory=list)
    anomalies: list[Anomaly] = field(default_factory=list)
    has_header_frame: bool = False


@dataclass
class ReplayReport:
    records: list[RecoveredRecord]
    batches: list[RecoveredBatch]
    segment_scans: list[SegmentScan]
    anomalies: list[Anomaly]
    duplicate_lsns: list[dict[str, Any]]
    conflicts: list[dict[str, Any]]
    recovery_seconds: float
    repaired_bytes: int

    @property
    def next_lsn(self) -> int:
        return max((record.lsn for record in self.records), default=0) + 1

    @property
    def next_batch_id(self) -> int:
        return max((batch.batch_id for batch in self.batches), default=0) + 1

    @property
    def lsn_sequence_ok(self) -> bool:
        return [record.lsn for record in self.records] == list(range(1, len(self.records) + 1))

    @property
    def consistent(self) -> bool:
        return not self.conflicts

    @property
    def ok(self) -> bool:
        return self.consistent

    @property
    def digest(self) -> str:
        digest = hashlib.sha256()
        for record in self.records:
            digest.update(record.lsn.to_bytes(8, "little"))
            digest.update(len(record.payload).to_bytes(4, "little"))
            digest.update(record.payload)
        return digest.hexdigest()

    def to_dict(self, *, include_records: bool = False) -> dict[str, Any]:
        data: dict[str, Any] = {
            "record_count": len(self.records),
            "batch_count": len(self.batches),
            "segment_count": len(self.segment_scans),
            "next_lsn": self.next_lsn,
            "next_batch_id": self.next_batch_id,
            "lsn_sequence_ok": self.lsn_sequence_ok,
            "consistent": self.consistent,
            "ok": self.ok,
            "digest": self.digest,
            "recovery_seconds": round(self.recovery_seconds, 6),
            "repaired_bytes": self.repaired_bytes,
            "duplicate_lsn_count": len(self.duplicate_lsns),
            "conflict_count": len(self.conflicts),
            "anomalies": [item.to_dict() for item in self.anomalies],
            "duplicate_lsns": self.duplicate_lsns,
            "conflicts": self.conflicts,
            "batch_boundaries": [batch.boundary for batch in self.batches],
        }
        if include_records:
            data["records"] = [record.to_dict() for record in self.records]
        return data


def scan_segment(
    storage: Storage,
    name: str,
    segment_id: int,
    *,
    max_payload: int = MAX_PAYLOAD_LEN,
) -> SegmentScan:
    scan = SegmentScan(name=name, segment_id=segment_id)
    file_obj = storage.open_read(name)
    try:
        offset = 0
        while True:
            header_bytes = _read_exact(file_obj, HEADER_SIZE)
            scan.consumed_bytes += len(header_bytes)
            if not header_bytes:
                scan.stop_reason = CLEAN_EOF
                break
            if len(header_bytes) < HEADER_SIZE:
                scan.stop_reason = TRUNCATED_HEADER
                scan.anomalies.append(
                    Anomaly(TRUNCATED_HEADER, name, segment_id, offset,
                            f"only {len(header_bytes)} header bytes")
                )
                break
            try:
                magic, version, frame_type, _flags, _batch, _base, _count, payload_len = (
                    decode_header(header_bytes)
                )
            except Exception as exc:
                scan.stop_reason = BAD_MAGIC
                scan.anomalies.append(Anomaly(BAD_MAGIC, name, segment_id, offset, str(exc)))
                break
            if magic != b"BCWL":
                scan.stop_reason = BAD_MAGIC
                scan.anomalies.append(Anomaly(BAD_MAGIC, name, segment_id, offset, "bad magic"))
                break
            if version != 1:
                scan.stop_reason = BAD_VERSION
                scan.anomalies.append(Anomaly(BAD_VERSION, name, segment_id, offset,
                                              f"unsupported version {version}"))
                break
            if payload_len > max_payload:
                scan.stop_reason = BAD_LENGTH
                scan.anomalies.append(Anomaly(BAD_LENGTH, name, segment_id, offset,
                                              f"payload length {payload_len} exceeds {max_payload}"))
                break
            body = _read_exact(file_obj, payload_len + CRC_SIZE)
            scan.consumed_bytes += len(body)
            frame_end = offset + HEADER_SIZE + payload_len + CRC_SIZE
            if len(body) < payload_len + CRC_SIZE:
                scan.stop_reason = TRUNCATED_FRAME
                scan.anomalies.append(
                    Anomaly(TRUNCATED_FRAME, name, segment_id, offset,
                            f"frame needs {payload_len + CRC_SIZE} body bytes, got {len(body)}")
                )
                break
            payload = body[:payload_len]
            stored_crc = int.from_bytes(body[payload_len : payload_len + CRC_SIZE], "little")
            calculated_crc = zlib.crc32(header_bytes + payload) & 0xFFFFFFFF
            if stored_crc != calculated_crc:
                scan.stop_reason = CRC_MISMATCH
                scan.anomalies.append(
                    Anomaly(CRC_MISMATCH, name, segment_id, offset,
                            f"stored={stored_crc:#010x} calculated={calculated_crc:#010x}")
                )
                break
            frame = Frame(
                frame_type=frame_type,
                batch_id=_batch,
                base_lsn=_base,
                record_count=_count,
                payload=payload,
                crc=stored_crc,
                crc_valid=True,
            )
            scan.frames.append((offset, frame))
            if frame_type == FRAME_SEGMENT_HEADER:
                scan.has_header_frame = True
            offset = frame_end
            scan.valid_end = offset
    finally:
        file_obj.close()
    return scan


def as_storage(target: str | Path | Storage) -> Storage:
    if hasattr(target, "list_names") and hasattr(target, "open_read"):
        return target
    return OsStorage(Path(target))


def recover_directory(
    target: str | Path | Storage,
    *,
    repair_torn: bool = True,
    max_payload: int = MAX_PAYLOAD_LEN,
) -> ReplayReport:
    started = time.perf_counter()
    storage = as_storage(target)
    storage.ensure_directory()

    names = [name for name in storage.list_names() if SEGMENT_NAME_RE.match(name)]
    names.sort(key=lambda name: (segment_id_from_name(name) or 0, name))

    scans: list[SegmentScan] = []
    anomalies: list[Anomaly] = []
    repaired_bytes = 0
    for name in names:
        segment_id = segment_id_from_name(name) or 0
        scan = scan_segment(storage, name, segment_id, max_payload=max_payload)
        scans.append(scan)
        anomalies.extend(scan.anomalies)
        if repair_torn and scan.stop_reason != CLEAN_EOF and scan.valid_end < scan.consumed_bytes:
            before = scan.consumed_bytes
            storage.truncate(name, scan.valid_end)
            repaired_bytes += max(0, before - scan.valid_end)

    records: list[RecoveredRecord] = []
    batches: list[RecoveredBatch] = []
    by_lsn: dict[int, RecoveredRecord] = {}
    duplicate_lsns: list[dict[str, Any]] = []
    conflicts: list[dict[str, Any]] = []

    for scan in scans:
        for frame_offset, frame in scan.frames:
            if frame.frame_type == FRAME_SEGMENT_HEADER:
                continue
            if frame.frame_type != FRAME_BATCH:
                anomalies.append(Anomaly("unknown_frame_type", scan.name, scan.segment_id,
                                         frame_offset, f"type {frame.frame_type}"))
                continue
            try:
                payload_records = decode_batch_payload(frame.payload)
            except Exception as exc:
                anomalies.append(Anomaly(BAD_BATCH_PAYLOAD, scan.name, scan.segment_id,
                                         frame_offset, str(exc)))
                conflicts.append({"kind": BAD_BATCH_PAYLOAD, "batch_id": frame.batch_id,
                                  "offset": frame_offset, "message": str(exc)})
                continue
            if frame.record_count != len(payload_records):
                anomalies.append(Anomaly(
                    BAD_BATCH_PAYLOAD, scan.name, scan.segment_id, frame_offset,
                    f"header count {frame.record_count} != payload count {len(payload_records)}",
                ))
            batch = RecoveredBatch(
                batch_id=frame.batch_id,
                base_lsn=frame.base_lsn,
                last_lsn=frame.base_lsn + len(payload_records) - 1,
                record_count=len(payload_records),
                segment_id=scan.segment_id,
                frame_offset=frame_offset,
                frame_size=frame.frame_size,
            )
            batches.append(batch)
            for seq, payload in enumerate(payload_records):
                lsn = frame.base_lsn + seq
                record = RecoveredRecord(
                    lsn=lsn,
                    batch_id=frame.batch_id,
                    sequence_in_batch=seq,
                    payload=payload,
                    segment_id=scan.segment_id,
                    frame_offset=frame_offset,
                    frame_size=frame.frame_size,
                )
                previous = by_lsn.get(lsn)
                if previous is None:
                    by_lsn[lsn] = record
                    records.append(record)
                elif previous.payload == payload and previous.batch_id == record.batch_id:
                    duplicate_lsns.append({
                        "lsn": lsn,
                        "first_segment_id": previous.segment_id,
                        "duplicate_segment_id": record.segment_id,
                        "batch_id": record.batch_id,
                        "identical": True,
                    })
                else:
                    duplicate_lsns.append({
                        "lsn": lsn,
                        "first_segment_id": previous.segment_id,
                        "duplicate_segment_id": record.segment_id,
                        "batch_id": record.batch_id,
                        "identical": previous.payload == payload,
                    })
                    conflicts.append({
                        "kind": CONFLICTING_LSN,
                        "lsn": lsn,
                        "existing_batch_id": previous.batch_id,
                        "incoming_batch_id": record.batch_id,
                    })

    records.sort(key=lambda record: record.lsn)
    expected_lsns = list(range(1, len(records) + 1))
    actual_lsns = [record.lsn for record in records]
    if actual_lsns != expected_lsns:
        missing = sorted(set(expected_lsns) - set(actual_lsns))
        extra = sorted(set(actual_lsns) - set(expected_lsns))
        anomalies.append(Anomaly(
            LSN_GAP, "<directory>", None, 0,
            f"LSN sequence mismatch missing={missing[:20]} extra={extra[:20]}",
        ))

    return ReplayReport(
        records=records,
        batches=batches,
        segment_scans=scans,
        anomalies=anomalies,
        duplicate_lsns=duplicate_lsns,
        conflicts=conflicts,
        recovery_seconds=time.perf_counter() - started,
        repaired_bytes=repaired_bytes,
    )


def replay_directory(target: str | Path | Storage) -> ReplayReport:
    return recover_directory(target, repair_torn=False)
