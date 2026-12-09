"""Online segment-rolling write-ahead log.

The write path serializes frame assignment and file appends with one lock.
Rotation prepares the next segment outside that lock, then performs a short
atomic active-pointer swap. Writers continue appending to the old segment
until the swap and immediately use the new segment afterwards; no write-pause
mode exists.
"""

from __future__ import annotations

import os
import threading
import time
from dataclasses import dataclass
from typing import Optional

from .errors import (
    PayloadTooLargeError,
    WalClosedError,
    WalCorruptionError,
    WalLockError,
    WalRotationError,
)
from .frame import DEFAULT_MAX_PAYLOAD, Record, encode_record
from .recovery import RecoveryReport, recover_root
from .segment import (
    SegmentWriter,
    acquire_process_lock,
    discover_segment_ids,
    fsync_directory,
    release_process_lock,
    segment_path,
    write_seal_marker,
)


@dataclass(frozen=True)
class RotationReport:
    rotation_id: int
    old_segment_id: int
    new_segment_id: int
    old_records: int
    old_bytes: int
    elapsed_ms: float
    reason: str
    seal_marker: str


class WalRoller:
    def __init__(
        self,
        root: str | os.PathLike[str],
        *,
        fsync: bool = True,
        segment_max_bytes: int = 16 * 1024 * 1024,
        auto_rotate: bool = False,
        max_payload: int = DEFAULT_MAX_PAYLOAD,
        repair_torn: bool = True,
        strict_recovery: bool = True,
    ) -> None:
        self.root = os.path.abspath(os.fspath(root))
        self.fsync = bool(fsync)
        self.segment_max_bytes = max(1, int(segment_max_bytes))
        self.auto_rotate = bool(auto_rotate)
        self.max_payload = int(max_payload)
        self.repair_torn = bool(repair_torn)
        self.strict_recovery = bool(strict_recovery)

        os.makedirs(self.root, exist_ok=True)
        self._lock = threading.RLock()
        self._condition = threading.Condition(self._lock)
        self._rotation_lock = threading.Lock()
        self._closed = False
        self._lock_fd: Optional[int] = None
        self._active: Optional[SegmentWriter] = None
        self._auto_thread: Optional[threading.Thread] = None
        self._auto_rotate_requested = False

        self._last_lsn = 0
        self._next_segment_id = 1
        self._rotation_count = 0
        self._append_count = 0
        self._append_bytes = 0
        self._rotation_latency_ms: list[float] = []
        self._append_latency_ms: list[float] = []

        try:
            try:
                self._lock_fd = acquire_process_lock(self.root)
            except OSError as exc:
                raise WalLockError(f"WAL directory is locked by another process: {self.root}") from exc
            self._recovery = recover_root(
                self.root,
                repair_torn=self.repair_torn,
                max_payload=self.max_payload,
            )
            if self.strict_recovery and not self._recovery.ok:
                raise WalCorruptionError("; ".join(self._recovery.errors))

            segment_ids = discover_segment_ids(self.root)
            if segment_ids:
                active_id = segment_ids[-1]
                active_path = segment_path(self.root, active_id)
                self._active = SegmentWriter.open_append(active_path, active_id)
                self._next_segment_id = active_id
                self._last_lsn = self._recovery.next_lsn - 1
            else:
                self._active = SegmentWriter.create(
                    self.root, 1, durable=self.fsync
                )
                self._next_segment_id = 1

            if self.auto_rotate:
                self._auto_thread = threading.Thread(
                    target=self._auto_rotate_loop,
                    name="wal-auto-rotate",
                    daemon=True,
                )
                self._auto_thread.start()
        except BaseException:
            self._cleanup_failed_open()
            raise

    @property
    def committed_lsn(self) -> int:
        with self._lock:
            return self._last_lsn

    @property
    def active_segment_id(self) -> int:
        with self._lock:
            return self._active.segment_id if self._active else 0

    @property
    def rotation_count(self) -> int:
        with self._lock:
            return self._rotation_count

    @property
    def recovery_report(self) -> RecoveryReport:
        return self._recovery

    def stats(self) -> dict:
        with self._lock:
            latencies = sorted(self._append_latency_ms)
            rotation_latencies = sorted(self._rotation_latency_ms)
            return {
                "root": self.root,
                "committed_lsn": self._last_lsn,
                "active_segment_id": (
                    self._active.segment_id if self._active else 0
                ),
                "segment_count": self._next_segment_id,
                "rotation_count": self._rotation_count,
                "append_count": self._append_count,
                "append_bytes": self._append_bytes,
                "append_p50_ms": _percentile(latencies, 0.50),
                "append_p95_ms": _percentile(latencies, 0.95),
                "append_p99_ms": _percentile(latencies, 0.99),
                "append_max_ms": latencies[-1] if latencies else 0.0,
                "rotation_p50_ms": _percentile(rotation_latencies, 0.50),
                "rotation_p99_ms": _percentile(rotation_latencies, 0.99),
                "rotation_max_ms": (
                    rotation_latencies[-1] if rotation_latencies else 0.0
                ),
                "closed": self._closed,
            }

    def __enter__(self) -> "WalRoller":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()

    def append(
        self,
        payload: bytes | bytearray | memoryview | str,
        *,
        durable: Optional[bool] = None,
    ) -> Record:
        """Append one ordered record and return its committed metadata."""
        if isinstance(payload, str):
            payload = payload.encode("utf-8")
        if not isinstance(payload, (bytes, bytearray, memoryview)):
            raise TypeError("WAL payload must be bytes-like or str")
        payload_bytes = bytes(payload)
        if len(payload_bytes) > self.max_payload:
            raise PayloadTooLargeError(
                f"payload {len(payload_bytes)} exceeds {self.max_payload}"
            )
        should_fsync = self.fsync if durable is None else bool(durable)
        started = time.perf_counter()

        with self._lock:
            if self._closed:
                raise WalClosedError("WAL is closed")
            segment = self._active
            if segment is None or segment.closed:
                raise WalClosedError("active segment is unavailable")

            lsn = self._last_lsn + 1
            offset = segment.size
            frame = encode_record(lsn, segment.segment_id, payload_bytes)
            segment.append(frame)
            if should_fsync:
                segment.fsync()

            self._last_lsn = lsn
            self._append_count += 1
            self._append_bytes += len(frame)
            self._append_latency_ms.append(
                (time.perf_counter() - started) * 1000.0
            )
            self._condition.notify_all()

            if self.auto_rotate and segment.size >= self.segment_max_bytes:
                self._auto_rotate_requested = True
                self._condition.notify_all()

            return Record(
                lsn=lsn,
                segment_id=segment.segment_id,
                offset=offset,
                payload=payload_bytes,
                frame_size=len(frame),
            )

    def wait_for_lsn(self, lsn: int, timeout: Optional[float] = None) -> bool:
        deadline = None if timeout is None else time.monotonic() + timeout
        with self._condition:
            while self._last_lsn < lsn and not self._closed:
                remaining = None if deadline is None else deadline - time.monotonic()
                if remaining is not None and remaining <= 0:
                    return False
                self._condition.wait(remaining)
            return self._last_lsn >= lsn

    def _auto_rotate_loop(self) -> None:
        while True:
            with self._condition:
                while not self._closed and not self._auto_rotate_requested:
                    self._condition.wait(timeout=0.05)
                if self._closed:
                    return
                self._auto_rotate_requested = False
            try:
                self.rotate(reason="segment-size")
            except WalClosedError:
                return
            except Exception as exc:  # pragma: no cover - surfaced by status
                self._auto_rotate_error = exc
                return

    def rotate(self, *, reason: str = "manual") -> RotationReport:
        """Create the next generation and atomically switch the active tail.

        Segment creation and old-segment sealing happen without holding the
        append lock. The pointer swap itself is one short critical section.
        """
        if self._closed:
            raise WalClosedError("WAL is closed")
        started = time.perf_counter()

        with self._rotation_lock:
            with self._lock:
                if self._closed:
                    raise WalClosedError("WAL is closed")
                old_segment = self._active
                if old_segment is None:
                    raise WalRotationError("no active segment")
                new_segment_id = self._next_segment_id + 1
                self._next_segment_id = new_segment_id

            new_segment = SegmentWriter.create(
                self.root, new_segment_id, durable=self.fsync
            )
            try:
                if self.fsync:
                    fsync_directory(self.root)
            except BaseException:
                new_segment.close(durable=False)
                try:
                    os.unlink(new_segment.path)
                except OSError:
                    pass
                raise

            with self._lock:
                if self._closed:
                    new_segment.close(durable=False)
                    raise WalClosedError("WAL is closed during rotation")
                self._active = new_segment
                old_segment.mark_sealed()
                rotation_id = self._rotation_count + 1
                self._rotation_count = rotation_id
                old_records = old_segment.record_count
                old_bytes = old_segment.size
                last_lsn = self._last_lsn
                elapsed_ms = (time.perf_counter() - started) * 1000.0
                self._rotation_latency_ms.append(elapsed_ms)
                self._condition.notify_all()

            old_segment.close(durable=self.fsync)
            marker_path = write_seal_marker(
                old_segment,
                last_lsn=last_lsn,
                rotation_count=rotation_id,
                durable=self.fsync,
            )

            return RotationReport(
                rotation_id=rotation_id,
                old_segment_id=old_segment.segment_id,
                new_segment_id=new_segment_id,
                old_records=old_records,
                old_bytes=old_bytes,
                elapsed_ms=elapsed_ms,
                reason=reason,
                seal_marker=marker_path,
            )

    def scan(self, *, repair_torn: bool = False) -> RecoveryReport:
        return recover_root(
            self.root,
            repair_torn=repair_torn,
            max_payload=self.max_payload,
        )

    def read_all(self) -> list[Record]:
        return self.scan().records

    def tail(self, limit: int = 100) -> list[Record]:
        if limit <= 0:
            return []
        return self.read_all()[-limit:]

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._condition.notify_all()

        auto_thread = self._auto_thread
        if auto_thread is not None and auto_thread.is_alive():
            auto_thread.join(timeout=1.0)

        with self._rotation_lock:
            with self._lock:
                active = self._active
                self._active = None
                last_lsn = self._last_lsn
                rotation_count = self._rotation_count

            if active is not None:
                try:
                    active.close(durable=self.fsync)
                    write_seal_marker(
                        active,
                        last_lsn=last_lsn,
                        rotation_count=rotation_count,
                        durable=self.fsync,
                    )
                except OSError:
                    pass

        if self._lock_fd is not None:
            release_process_lock(self._lock_fd)
            self._lock_fd = None

    def _cleanup_failed_open(self) -> None:
        active = getattr(self, "_active", None)
        if active is not None:
            try:
                active.close(durable=False)
            except OSError:
                pass
        lock_fd = getattr(self, "_lock_fd", None)
        if lock_fd is not None:
            try:
                release_process_lock(lock_fd)
            except OSError:
                pass
        self._lock_fd = None


def _percentile(values: list[float], quantile: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, int(round(quantile * (len(ordered) - 1))))
    return ordered[index]
