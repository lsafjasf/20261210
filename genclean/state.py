"""Persistent state machine and inter-process locking for cleanup runs.

All durable state lives under ``<root>/state``:

* ``state.json``       -- phase, revision, explicit ownership of both
  generations and the rollback backup; written atomically with monotonic
  revisions so a torn write can never replace a good state.
* ``cleanup.lock``     -- a lockfile held for the duration of a mutating
  process; stale locks from dead processes are detected via the lock owner's
  live ``flock`` and may be broken explicitly on restart.
* ``runs/<run_id>/``   -- per-run manifest, event log and rollback tree.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import tempfile
import time
import uuid
from dataclasses import dataclass
from typing import Any

STATE_VERSION = 1

PHASE_IDLE = "idle"
PHASE_STAGED = "staged"
PHASE_NEW_ACTIVE = "new_active"
PHASE_CLEANUP_RUNNING = "cleanup_running"
PHASE_CLEANUP_PAUSED = "cleanup_paused"
PHASE_ROLLING_BACK = "rolling_back"
PHASE_ROLLED_BACK = "rolled_back"
PHASE_COMPLETED = "completed"


class StateError(RuntimeError):
    """Raised on invalid state transitions or corrupt persisted state."""


class LockBusy(RuntimeError):
    """Raised when another live process already holds the cleanup lock."""


def now_ns() -> int:
    return time.monotonic_ns()


def wall_ns() -> int:
    return time.time_ns()


def new_worker_id() -> str:
    return f"{os.getpid():06x}-{uuid.uuid4().hex[:8]}"


def atomic_write_json(path: str, payload: dict[str, Any]) -> None:
    """Write JSON via a temp file in the same directory, then atomically rename."""

    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(prefix=".state-", suffix=".tmp", dir=directory)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, path)
        directory_fd = os.open(directory, os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    except BaseException:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(tmp_path)
        raise


@dataclass
class StateStore:
    """JSON-backed state with monotonic revisions and an ownership snapshot."""

    root: str
    state_path: str
    lock_path: str
    _data: dict[str, Any]

    @classmethod
    def open(cls, root: str) -> "StateStore":
        root = os.path.abspath(root)
        state_dir = os.path.join(root, "state")
        os.makedirs(state_dir, exist_ok=True)
        state_path = os.path.join(state_dir, "state.json")
        lock_path = os.path.join(state_dir, "cleanup.lock")
        if os.path.exists(state_path):
            with open(state_path, encoding="utf-8") as handle:
                data = json.load(handle)
            if int(data.get("version", 0)) != STATE_VERSION:
                raise StateError(
                    f"unsupported state version: {data.get('version')!r}"
                )
        else:
            data = cls._initial_data()
            atomic_write_json(state_path, data)
        return cls(root=root, state_path=state_path, lock_path=lock_path, _data=data)

    @staticmethod
    def _initial_data() -> dict[str, Any]:
        return {
            "version": STATE_VERSION,
            "revision": 0,
            "phase": PHASE_IDLE,
            "active_generation": None,
            "candidate_generation": None,
            "old_generation": None,
            "run_id": None,
            "worker_id": None,
            "ownership": {
                "serving": None,
                "candidate": None,
                "cleanup": None,
                "rollback_backup": None,
            },
            "deleted": [],
            "total_entries": 0,
            "total_deleted": 0,
            "rollback_reason": None,
            "rollback_started_ns": None,
            "rollback_completed_ns": None,
            "cleanup_deadline_ns": None,
            "last_recovery": None,
            "updated_at_ns": wall_ns(),
        }

    @property
    def data(self) -> dict[str, Any]:
        return self._data

    @property
    def phase(self) -> str:
        return str(self._data["phase"])

    @property
    def revision(self) -> int:
        return int(self._data["revision"])

    def get(self, key: str, default: Any = None) -> Any:
        return self._data.get(key, default)

    def require_phase(self, *phases: str) -> None:
        if self.phase not in phases:
            raise StateError(
                f"operation requires phase {phases}, current phase is "
                f"{self.phase!r}"
            )

    def commit(
        self,
        phase: str | None = None,
        worker_id: str | None = None,
        **changes: Any,
    ) -> dict[str, Any]:
        """Apply changes, bump the revision and persist atomically."""

        next_data = json.loads(json.dumps(self._data))
        if phase is not None:
            next_data["phase"] = phase
        if worker_id is not None:
            next_data["worker_id"] = worker_id
        for key, value in changes.items():
            next_data[key] = value
        next_data["revision"] = int(next_data["revision"]) + 1
        next_data["updated_at_ns"] = wall_ns()
        atomic_write_json(self.state_path, next_data)
        self._data = next_data
        return next_data

    def run_dir(self, run_id: str | None = None) -> str:
        run_id = run_id or self._data.get("run_id")
        if not run_id:
            raise StateError("no active run id in state")
        path = os.path.join(self.root, "state", "runs", run_id)
        os.makedirs(path, exist_ok=True)
        return path

    def lock(self, *, break_stale: bool = False) -> "CleanupLock":
        return CleanupLock.acquire(self.lock_path, store=self, break_stale=break_stale)


class CleanupLock:
    """``flock``-based exclusive lock with owner metadata for diagnostics."""

    def __init__(self, fd: int, path: str, worker_id: str) -> None:
        self._fd = fd
        self.path = path
        self.worker_id = worker_id

    @classmethod
    def acquire(
        cls,
        path: str,
        *,
        break_stale: bool,
        store: StateStore,
    ) -> "CleanupLock":
        os.makedirs(os.path.dirname(path), exist_ok=True)
        fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
        locked = False
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                owner = cls._read_owner(fd)
                # The kernel releases flock automatically when the owning
                # process exits, so a failed attempt always means a live
                # holder.  ``break_stale`` only documents restart intent;
                # stealing a live lock is never allowed.
                raise LockBusy(
                    f"cleanup lock {path} is held by {owner or 'another process'}"
                ) from exc
            locked = True
            worker_id = new_worker_id()
            os.ftruncate(fd, 0)
            os.lseek(fd, 0, os.SEEK_SET)
            os.write(
                fd,
                json.dumps(
                    {
                        "worker_id": worker_id,
                        "pid": os.getpid(),
                        "acquired_at_ns": wall_ns(),
                        "phase": store.phase,
                        "run_id": store.get("run_id"),
                    },
                    sort_keys=True,
                ).encode("utf-8"),
            )
            os.fsync(fd)
            return cls(fd, path, worker_id)
        except BaseException:
            if locked:
                with contextlib.suppress(OSError):
                    fcntl.flock(fd, fcntl.LOCK_UN)
            with contextlib.suppress(OSError):
                os.close(fd)
            raise

    @staticmethod
    def _read_owner(fd: int) -> str | None:
        with contextlib.suppress(OSError, json.JSONDecodeError):
            os.lseek(fd, 0, os.SEEK_SET)
            raw = os.read(fd, 4096).decode("utf-8")
            return str(json.loads(raw).get("worker_id"))
        return None

    def refresh(self, store: StateStore) -> None:
        os.ftruncate(self._fd, 0)
        os.lseek(self._fd, 0, os.SEEK_SET)
        os.write(
            self._fd,
            json.dumps(
                {
                    "worker_id": self.worker_id,
                    "pid": os.getpid(),
                    "acquired_at_ns": wall_ns(),
                    "phase": store.phase,
                    "run_id": store.get("run_id"),
                },
                sort_keys=True,
            ).encode("utf-8"),
        )
        os.fsync(self._fd)

    def release(self) -> None:
        with contextlib.suppress(OSError):
            fcntl.flock(self._fd, fcntl.LOCK_UN)
        with contextlib.suppress(OSError):
            os.close(self._fd)

    def __enter__(self) -> "CleanupLock":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.release()
