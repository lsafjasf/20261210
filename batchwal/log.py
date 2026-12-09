"""Concurrent batch commit log with strict acknowledgment boundaries."""

from __future__ import annotations
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Sequence

from .errors import CorruptLogError, WalClosedError
from .frame import (
    FRAME_SEGMENT_HEADER,
    encode_batch_frame,
    encode_frame,
)
from .recovery import ReplayReport, recover_directory, segment_name
from .storage import FaultyStorage, OsStorage, Storage

DEFAULT_SEGMENT_MAX_BYTES = 16 * 1024 * 1024
DEFAULT_MAX_FRAME_BYTES = 64 * 1024 * 1024


@dataclass(frozen=True)
class CommitAck:
    batch_id: int
    base_lsn: int
    last_lsn: int
    record_count: int
    segment_id: int
    offset: int
    frame_size: int
    durable: bool = True

    @property
    def lsn_range(self) -> tuple[int, int]:
        return self.base_lsn, self.last_lsn

    @property
    def boundary(self) -> dict[str, int | bool]:
        return {
            "batch_id": self.batch_id,
            "base_lsn": self.base_lsn,
            "last_lsn": self.last_lsn,
            "record_count": self.record_count,
            "segment_id": self.segment_id,
            "offset": self.offset,
            "frame_end": self.offset + self.frame_size,
            "frame_size": self.frame_size,
            "durable": self.durable,
        }

    def to_dict(self) -> dict[str, object]:
        return dict(self.boundary)


def _coerce_record(record: bytes | str | bytearray | memoryview) -> bytes:
    if isinstance(record, str):
        return record.encode("utf-8")
    if isinstance(record, (bytes, bytearray, memoryview)):
        return bytes(record)
    raise TypeError("batch records must be bytes-like or str")


class BatchCommitLog:
    """Append batches and acknowledge only after the frame is fsynced.

    All LSN assignment, frame append, segment rotation, and fsync operations
    for a commit happen under one reentrant lock.  Concurrent callers therefore
    receive disjoint, contiguous LSN ranges and never interleave frame bytes.
    """

    def __init__(
        self,
        root: str | Path | None = None,
        *,
        storage: Storage | None = None,
        segment_max_bytes: int = DEFAULT_SEGMENT_MAX_BYTES,
        max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES,
        repair_torn: bool = True,
        acquire_process_lock: bool = True,
    ) -> None:
        if storage is None:
            if root is None:
                raise ValueError("either root or storage must be provided")
            storage = OsStorage(root)
        self.storage: Storage = storage
        self.segment_max_bytes = max(64, int(segment_max_bytes))
        self.max_frame_bytes = int(max_frame_bytes)
        self._lock = threading.RLock()
        self._closed = False
        self._rotation_count = 0
        self._commit_count = 0
        self._record_count = 0
        self._initial_record_count = 0
        self._append_bytes = 0
        self._commit_seconds_total = 0.0
        self._commit_seconds_max = 0.0

        if acquire_process_lock and isinstance(self.storage, OsStorage):
            self.storage.acquire_process_lock()

        self.recovery_report: ReplayReport = recover_directory(
            self.storage, repair_torn=repair_torn
        )
        self._initial_record_count = len(self.recovery_report.records)
        if not self.recovery_report.consistent:
            errors = "; ".join(str(item) for item in self.recovery_report.conflicts[:5])
            raise CorruptLogError(f"refusing to open inconsistent WAL: {errors}")

        scans = self.recovery_report.segment_scans
        if scans:
            active_scan = scans[-1]
            self._segment_id = active_scan.segment_id
            self._active_name = segment_name(self._segment_id)
            self._active = self.storage.open_append(self._active_name)
            self._active_size = self._active.size
        else:
            self._segment_id = 1
            self._active_name = segment_name(1)
            self._active = self.storage.open_append(self._active_name)
            header = encode_frame(FRAME_SEGMENT_HEADER, 1, 0)
            self._active.write_all(header)
            self._active.fsync()
            self.storage.fsync_directory()
            self._active_size = len(header)

        self._next_lsn = self.recovery_report.next_lsn
        self._next_batch_id = self.recovery_report.next_batch_id

    @property
    def next_lsn(self) -> int:
        with self._lock:
            return self._next_lsn

    @property
    def committed_record_count(self) -> int:
        with self._lock:
            return self._initial_record_count + self._record_count

    @property
    def active_segment_id(self) -> int:
        with self._lock:
            return self._segment_id

    def stats(self) -> dict[str, object]:
        with self._lock:
            average = (
                self._commit_seconds_total / self._commit_count
                if self._commit_count
                else 0.0
            )
            return {
                "commits": self._commit_count,
                "records_appended": self._record_count,
                "append_bytes": self._append_bytes,
                "active_segment_id": self._segment_id,
                "active_segment_bytes": self._active_size,
                "rotation_count": self._rotation_count,
                "next_lsn": self._next_lsn,
                "commit_avg_ms": round(average * 1000, 6),
                "commit_max_ms": round(self._commit_seconds_max * 1000, 6),
                "recovery_seconds": round(self.recovery_report.recovery_seconds, 6),
                "duplicate_lsns_recovered": len(self.recovery_report.duplicate_lsns),
            }

    def commit_batch(
        self,
        records: Sequence[bytes | str | bytearray | memoryview],
        *,
        batch_id: int | None = None,
    ) -> CommitAck:
        normalized = [_coerce_record(record) for record in records]
        if not normalized:
            raise ValueError("a batch must contain at least one record")
        started = time.perf_counter()

        with self._lock:
            if self._closed:
                raise WalClosedError("BatchCommitLog is closed")

            if batch_id is None:
                assigned_batch_id = self._next_batch_id
                self._next_batch_id += 1
            else:
                if not isinstance(batch_id, int) or isinstance(batch_id, bool) or batch_id <= 0:
                    raise ValueError("batch_id must be a positive integer")
                assigned_batch_id = batch_id
                self._next_batch_id = max(self._next_batch_id, batch_id + 1)

            base_lsn = self._next_lsn
            frame = encode_batch_frame(assigned_batch_id, base_lsn, normalized)
            if len(frame) > self.max_frame_bytes:
                raise ValueError(
                    f"batch frame {len(frame)} bytes exceeds max_frame_bytes={self.max_frame_bytes}"
                )

            if self._active_size > 0 and self._active_size + len(frame) > self.segment_max_bytes:
                self._rotate_segment_locked()

            offset = self._active_size
            self._active.write_all(frame)
            self._active_size += len(frame)
            self._active.fsync()

            last_lsn = base_lsn + len(normalized) - 1
            self._next_lsn = last_lsn + 1
            self._commit_count += 1
            self._record_count += len(normalized)
            self._append_bytes += len(frame)
            elapsed = time.perf_counter() - started
            self._commit_seconds_total += elapsed
            self._commit_seconds_max = max(self._commit_seconds_max, elapsed)

            return CommitAck(
                batch_id=assigned_batch_id,
                base_lsn=base_lsn,
                last_lsn=last_lsn,
                record_count=len(normalized),
                segment_id=self._segment_id,
                offset=offset,
                frame_size=len(frame),
            )

    def append(self, record: bytes | str) -> CommitAck:
        return self.commit_batch([record])

    def _rotate_segment_locked(self) -> None:
        new_segment_id = self._segment_id + 1
        name = segment_name(new_segment_id)
        new_file = self.storage.open_append(name)
        header = encode_frame(FRAME_SEGMENT_HEADER, new_segment_id, 0)
        new_file.write_all(header)
        new_file.fsync()
        self.storage.fsync_directory()

        old_file = self._active
        self._active = new_file
        self._active_name = name
        self._segment_id = new_segment_id
        self._active_size = len(header)
        self._rotation_count += 1
        old_file.close()

    def replay(self, *, repair_torn: bool = False) -> ReplayReport:
        return recover_directory(self.storage, repair_torn=repair_torn)

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            try:
                self._active.fsync()
                self._active.close()
            finally:
                if isinstance(self.storage, OsStorage):
                    self.storage.release_process_lock()

    def __enter__(self) -> "BatchCommitLog":
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.close()
