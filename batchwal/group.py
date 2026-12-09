"""Coalescing group-commit log.

Concurrent ``commit_batch`` calls are queued and a single flusher appends the
whole group, fsyncs the touched segment boundaries, and only then completes
each caller's event.  A longer ``flush_interval_ms`` trades small latency for
fewer fsyncs; no caller is acknowledged before its frame is in a durable group
barrier.
"""

from __future__ import annotations
import queue
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Sequence

from .log import BatchCommitLog, CommitAck, _coerce_record
from .frame import encode_batch_frame


@dataclass
class _GroupRequest:
    batch_id: int
    base_lsn: int
    record_count: int
    frame: bytes
    event: threading.Event
    segment_id: int = 0
    offset: int = 0
    ack: CommitAck | None = None
    error: BaseException | None = None


class GroupCommitLog(BatchCommitLog):
    def __init__(
        self,
        root: str | Path | None = None,
        *,
        storage=None,
        segment_max_bytes: int = 16 * 1024 * 1024,
        max_frame_bytes: int = 64 * 1024 * 1024,
        repair_torn: bool = True,
        acquire_process_lock: bool = True,
        flush_interval_ms: float = 2.0,
        max_group_bytes: int = 4 * 1024 * 1024,
        max_group_requests: int = 256,
    ) -> None:
        super().__init__(
            root,
            storage=storage,
            segment_max_bytes=segment_max_bytes,
            max_frame_bytes=max_frame_bytes,
            repair_torn=repair_torn,
            acquire_process_lock=acquire_process_lock,
        )
        self.flush_interval_seconds = max(0.0, float(flush_interval_ms) / 1000.0)
        self.max_group_bytes = int(max_group_bytes)
        self.max_group_requests = int(max_group_requests)
        self._queue: queue.Queue[_GroupRequest | None] = queue.Queue()
        self._group_count = 0
        self._group_request_total = 0
        self._group_size_max = 0
        self._group_flush_seconds_total = 0.0
        self._fatal_error: BaseException | None = None
        self._flusher = threading.Thread(
            target=self._run_flusher,
            name="batchwal-group-flusher",
            daemon=True,
        )
        self._flusher.start()

    def commit_batch(
        self,
        records: Sequence[bytes | str | bytearray | memoryview],
        *,
        batch_id: int | None = None,
    ) -> CommitAck:
        normalized = [_coerce_record(record) for record in records]
        if not normalized:
            raise ValueError("a batch must contain at least one record")

        with self._lock:
            if self._closed:
                raise RuntimeError("GroupCommitLog is closed")
            if self._fatal_error is not None:
                raise self._fatal_error

            if batch_id is None:
                assigned_batch_id = self._next_batch_id
                self._next_batch_id += 1
            else:
                if not isinstance(batch_id, int) or isinstance(batch_id, bool) or batch_id <= 0:
                    raise ValueError("batch_id must be a positive integer")
                assigned_batch_id = batch_id
                self._next_batch_id = max(self._next_batch_id, batch_id + 1)

            base_lsn = self._next_lsn
            self._next_lsn += len(normalized)
            frame = encode_batch_frame(assigned_batch_id, base_lsn, normalized)
            if len(frame) > self.max_frame_bytes:
                raise ValueError("batch frame exceeds max_frame_bytes")
            request = _GroupRequest(
                batch_id=assigned_batch_id,
                base_lsn=base_lsn,
                record_count=len(normalized),
                frame=frame,
                event=threading.Event(),
            )
            self._queue.put(request)
        request.event.wait()
        if request.error is not None:
            raise request.error
        assert request.ack is not None
        return request.ack

    def group_stats(self) -> dict[str, object]:
        with self._lock:
            average = (
                self._group_flush_seconds_total / self._group_count
                if self._group_count
                else 0.0
            )
            return {
                "group_count": self._group_count,
                "group_request_total": self._group_request_total,
                "group_size_avg": (
                    self._group_request_total / self._group_count if self._group_count else 0
                ),
                "group_size_max": self._group_size_max,
                "group_flush_avg_ms": round(average * 1000, 6),
                "flush_interval_ms": self.flush_interval_seconds * 1000,
                "fatal_error": repr(self._fatal_error) if self._fatal_error else None,
            }

    def _drain_group(self, first: _GroupRequest) -> list[_GroupRequest]:
        group = [first]
        group_bytes = len(first.frame)
        deadline = time.perf_counter() + self.flush_interval_seconds
        while len(group) < self.max_group_requests and group_bytes < self.max_group_bytes:
            if self.flush_interval_seconds <= 0:
                try:
                    item = self._queue.get_nowait()
                except queue.Empty:
                    break
            else:
                timeout = deadline - time.perf_counter()
                if timeout <= 0:
                    break
                try:
                    item = self._queue.get(timeout=timeout)
                except queue.Empty:
                    break
            if item is None:
                self._queue.put(None)
                break
            group.append(item)
            group_bytes += len(item.frame)
        return group

    def _run_flusher(self) -> None:
        while True:
            first = self._queue.get()
            if first is None:
                return
            group = self._drain_group(first)
            started = time.perf_counter()
            try:
                self._flush_group(group)
            except BaseException as exc:  # complete all waiters with the failure
                self._fatal_error = exc
                for request in group:
                    request.error = exc
                    request.event.set()
                return
            finally:
                elapsed = time.perf_counter() - started
                with self._lock:
                    self._group_count += 1
                    self._group_request_total += len(group)
                    self._group_size_max = max(self._group_size_max, len(group))
                    self._group_flush_seconds_total += elapsed

    def _flush_group(self, group: list[_GroupRequest]) -> None:
        with self._lock:
            for request in group:
                frame = request.frame
                if self._active_size > 0 and self._active_size + len(frame) > self.segment_max_bytes:
                    self._active.fsync()
                    self._rotate_segment_locked()
                request.segment_id = self._segment_id
                request.offset = self._active_size
                self._active.write_all(frame)
                self._active_size += len(frame)
                self._append_bytes += len(frame)

            self._active.fsync()

            for request in group:
                last_lsn = request.base_lsn + request.record_count - 1
                request.ack = CommitAck(
                    batch_id=request.batch_id,
                    base_lsn=request.base_lsn,
                    last_lsn=last_lsn,
                    record_count=request.record_count,
                    segment_id=request.segment_id,
                    offset=request.offset,
                    frame_size=len(request.frame),
                )
                self._commit_count += 1
                self._record_count += request.record_count
                request.event.set()

    def close(self) -> None:
        self._queue.put(None)
        self._flusher.join(timeout=10)
        super().close()
