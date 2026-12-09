from __future__ import annotations

import json
import os
import threading
from pathlib import Path

from .models import AcknowledgedWrite, FenceSnapshot


class DurableWriteLedger:
    """Append-only record of writes that were acknowledged to clients.

    A write is appended and fsynced before the commit path can return success.
    The high watermark is therefore the minimum LSN a promoted replica must
    have applied to preserve every acknowledged write.
    """

    def __init__(self, path: str | Path | None = None) -> None:
        self._path = Path(path) if path is not None else None
        self._lock = threading.RLock()
        self._records: list[AcknowledgedWrite] = []
        self._high_watermark = 0
        if self._path is not None:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            self._load()

    def _load(self) -> None:
        assert self._path is not None
        if not self._path.exists():
            return
        with self._path.open("r", encoding="utf-8") as handle:
            for line_number, raw_line in enumerate(handle, start=1):
                line = raw_line.strip()
                if not line:
                    continue
                try:
                    item = json.loads(line)
                    write = AcknowledgedWrite(**item)
                except (TypeError, ValueError, json.JSONDecodeError) as exc:
                    raise RuntimeError(
                        f"invalid ledger entry at line {line_number}"
                    ) from exc
                self._records.append(write)
                self._high_watermark = max(self._high_watermark, write.lsn)

    def record(self, write: AcknowledgedWrite) -> None:
        with self._lock:
            if self._path is not None:
                line = json.dumps(write.__dict__, separators=(",", ":"))
                with self._path.open("a", encoding="utf-8") as handle:
                    handle.write(line + "\n")
                    handle.flush()
                    os.fsync(handle.fileno())
            self._records.append(write)
            self._high_watermark = max(self._high_watermark, write.lsn)

    @property
    def high_watermark(self) -> int:
        with self._lock:
            return self._high_watermark

    @property
    def records(self) -> tuple[AcknowledgedWrite, ...]:
        with self._lock:
            return tuple(self._records)


class WriteAuthority:
    """Single durable write epoch used to fence old and new writers.

    Every write commit must check both the cluster and epoch under the same
    lock used by freeze. Freezing and reading the acknowledged high watermark
    are one atomic operation, so no acknowledged write can fall between the
    barrier and the replication target calculation.
    """

    def __init__(self, ledger: DurableWriteLedger) -> None:
        self._ledger = ledger
        self._lock = threading.RLock()
        self._epoch = 0
        self._writable_cluster: str | None = None
        self._rejected_writes = 0
        self._blocked_stale_writes = 0
        self._successful_stale_writes = 0

    def grant_initial(self, cluster_id: str, epoch: int = 1) -> None:
        with self._lock:
            if epoch <= self._epoch:
                raise ValueError("initial epoch must be newer than current epoch")
            if self._writable_cluster is not None:
                raise RuntimeError("a writable cluster is already active")
            self._epoch = epoch
            self._writable_cluster = cluster_id

    def acknowledge(
        self, write: AcknowledgedWrite, cluster_id: str, epoch: int
    ) -> bool:
        with self._lock:
            if epoch != self._epoch:
                self._rejected_writes += 1
                self._blocked_stale_writes += 1
                return False
            if self._writable_cluster != cluster_id:
                self._rejected_writes += 1
                return False
            self._ledger.record(write)
            return True

    def freeze_and_capture(self) -> FenceSnapshot:
        with self._lock:
            self._epoch += 1
            self._writable_cluster = None
            return FenceSnapshot(
                epoch=self._epoch,
                target_lsn=self._ledger.high_watermark,
            )

    def promote(self, cluster_id: str, epoch: int) -> None:
        with self._lock:
            if epoch != self._epoch:
                raise ValueError("promotion epoch does not match the fence epoch")
            if self._writable_cluster is not None:
                raise RuntimeError("cannot promote while another writer is active")
            self._writable_cluster = cluster_id

    def abort(self) -> None:
        with self._lock:
            self._writable_cluster = None

    @property
    def current_epoch(self) -> int:
        with self._lock:
            return self._epoch

    @property
    def writable_cluster(self) -> str | None:
        with self._lock:
            return self._writable_cluster

    @property
    def rejected_writes(self) -> int:
        with self._lock:
            return self._rejected_writes

    @property
    def blocked_stale_writes(self) -> int:
        with self._lock:
            return self._blocked_stale_writes

    @property
    def successful_stale_writes(self) -> int:
        with self._lock:
            return self._successful_stale_writes
