"""Client-facing persistent store with failure-visible commit semantics."""

from __future__ import annotations

import base64
import os
import threading
import time
from dataclasses import dataclass

from .errors import (
    CommitFailed,
    FlushError,
    StoreClosedError,
    WriteRejected,
)
from .events import FaultEventLog
from .journal import DurableJournal
from .monitor import REASON_DIRECTED, FaultMonitor


@dataclass(frozen=True)
class CommitAck:
    """Success acknowledgement returned only after a durable flush."""

    write_id: str
    dedup_key: str | None
    seq: int
    committed_at: float


class PersistentStore:
    """Durable keyed store that never acknowledges a failed flush."""

    def __init__(self, directory: str):
        self.directory = directory
        self._lock = threading.RLock()
        self._closed = True
        self._events: FaultEventLog | None = None
        self._journal: DurableJournal | None = None
        self._monitor: FaultMonitor | None = None
        self._commit_latencies_ms: list[float] = []

    # ------------------------------------------------------------- lifecycle
    def open(self) -> "PersistentStore":
        with self._lock:
            if not self._closed:
                return self
            os.makedirs(self.directory, exist_ok=True)
            self._events = FaultEventLog(os.path.join(self.directory, "fault-events.log")).open()
            self._journal = DurableJournal(
                os.path.join(self.directory, "journal.wal"), controller=self
            ).open()
            # Replay repaired any torn tail left by an unresolved fault; close
            # the corresponding open fault events so the store starts healthy.
            self._events.recover_pending()
            self._monitor = FaultMonitor(self._events, self._repair).start()
            self._closed = False
            return self

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            monitor, journal, events = self._monitor, self._journal, self._events
        monitor.stop()
        journal.close()
        events.close()

    def __enter__(self) -> "PersistentStore":
        return self.open()

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def _require_open(self) -> None:
        if self._closed:
            raise StoreClosedError("store is closed")

    # -------------------------------------------------------------- commits
    def commit(self, write_id: str, data: bytes, *, dedup_key: str | None = None) -> CommitAck:
        """Durably commit one write.

        Returns :class:`CommitAck` only after the flush/fsync succeeds. A flush
        failure raises :class:`CommitFailed` carrying the exact write id and
        fault event id; while degraded, writes raise :class:`WriteRejected`.
        """
        self._require_open()
        with self._lock:
            started = time.monotonic()
            active = self._monitor.active_event()
            if active is not None:
                raise WriteRejected(
                    write_id,
                    "store degraded pending journal repair",
                    event_id=active.event_id,
                )
            if dedup_key is not None:
                existing = self._journal.dedup_lookup(dedup_key)
                if existing is not None:
                    record = self._journal.get(existing)
                    return CommitAck(
                        write_id=existing,
                        dedup_key=dedup_key,
                        seq=record["seq"],
                        committed_at=started,
                    )
            try:
                record = self._journal.append_commit(write_id, data, dedup_key=dedup_key)
            except FlushError as exc:
                # Propagate the storage failure to the client as a failed
                # commit; a success acknowledgement is never produced.
                raise CommitFailed(
                    exc.write_id, exc.event_id, exc.reason, cause=exc
                ) from exc
            except Exception as exc:
                event = self._monitor.active_event()
                event_id = event.event_id if event is not None else None
                raise CommitFailed(
                    write_id, event_id or "unknown", str(exc), cause=exc
                ) from exc
            self._commit_latencies_ms.append((time.monotonic() - started) * 1000.0)
            return CommitAck(
                write_id=write_id,
                dedup_key=dedup_key,
                seq=record["seq"],
                committed_at=started,
            )

    # ---------------------------------------------------------------- reads
    def read(self, write_id: str) -> bytes | None:
        self._require_open()
        with self._lock:
            record = self._journal.get(write_id)
            if record is None:
                return None
            return base64.b64decode(record["data"])

    def contains(self, write_id: str) -> bool:
        self._require_open()
        with self._lock:
            return self._journal.contains(write_id)

    def confirmed_records(self) -> list[str]:
        self._require_open()
        with self._lock:
            return [record["write_id"] for record in self._journal.all_records()]

    # ------------------------------------------------------- fault injection
    def inject_fault(self, target_write_id: str, *, reason: str = REASON_DIRECTED) -> None:
        self._require_open()
        self._monitor.inject_fault(target_write_id, reason=reason)

    def inject_count_faults(self, targets: list[str]) -> None:
        self._require_open()
        self._monitor.inject_count(list(targets))

    def start_timed_fault_window(self, duration_s: float, failure_rate: float) -> None:
        self._require_open()
        self._monitor.start_timed_window(duration_s, failure_rate)

    def timed_window_remaining(self) -> float:
        self._require_open()
        return self._monitor.timed_window_remaining()

    # ------------------------------------------------------------ inspection
    @property
    def degraded(self) -> bool:
        return not self._closed and self._monitor.degraded

    def active_fault_event(self):
        self._require_open()
        return self._monitor.active_event()

    def fault_events(self):
        self._require_open()
        return self._monitor.all_events()

    def pause_recovery(self) -> None:
        self._require_open()
        self._monitor.pause_recovery()

    def resume_recovery(self) -> None:
        self._require_open()
        self._monitor.resume_recovery()

    def wait_recovered(self, timeout: float = 5.0) -> bool:
        self._require_open()
        return self._monitor.wait_recovered(timeout)

    def wait_healthy(self, timeout: float = 5.0) -> bool:
        self._require_open()
        return self._monitor.wait_healthy(timeout)

    def commit_latencies_ms(self) -> list[float]:
        return list(self._commit_latencies_ms)

    # --------------------------------------------------------------- repair
    def _repair(self, event) -> None:
        with self._lock:
            self._journal.repair_tail()

    # --------------------------------------------- journal controller protocol
    def check_write(self, write_id: str):
        return self._monitor.check_write(write_id)

    def on_flush_failure(self, write_id: str, reason: str):
        return self._monitor.on_flush_failure(write_id, reason)
