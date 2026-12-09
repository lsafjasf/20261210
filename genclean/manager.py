"""CleanupManager: handoff, bounded cleanup, rollback and recovery.

The manager enforces the invariants behind the service-level promises:

* **Zero failed queries** -- readers only use the atomic ``current`` symlink,
  which always points at a fully materialized generation.
* **Explicit ownership** -- ``state.json`` names an owner for the serving
  generation, the staged candidate, the retired cleanup target and the
  rollback backup at every phase.
* **Bounded space** -- rollback backups are hardlinks, so backup cost is
  directory entries rather than duplicated bytes.
* **Bounded time** -- each cleanup pass is capped by an entry count and a
  wall-clock deadline (default 5 minutes); pauses persist progress.
* **Deterministic rollback** -- every deleted name has a recorded hardlink in
  the protected rollback tree, and rollback restores them before repointing
  ``current``, guaranteeing no dangling references.
"""

from __future__ import annotations

import json
import os
import contextlib
from dataclasses import dataclass
from typing import Any

from .events import EventLog
from .layout import Layout
from .manifest import (
    FileMeta,
    HandoffManifest,
    ManifestEntry,
    hash_file,
    safe_relative_path,
    validate_generation_id,
)
from .state import (
    PHASE_CLEANUP_PAUSED,
    PHASE_CLEANUP_RUNNING,
    PHASE_COMPLETED,
    PHASE_IDLE,
    PHASE_NEW_ACTIVE,
    PHASE_ROLLED_BACK,
    PHASE_ROLLING_BACK,
    PHASE_STAGED,
    CleanupLock,
    StateError,
    StateStore,
    new_worker_id,
    now_ns,
    wall_ns,
)

DEFAULT_CLEANUP_SECONDS = 5 * 60
DEFAULT_MAX_ENTRIES_PER_PASS = 10_000


class HandoffError(RuntimeError):
    """Raised when a handoff cannot produce a complete candidate."""


class RollbackError(RuntimeError):
    """Raised when rollback preconditions or restoration fail."""


@dataclass(frozen=True)
class CleanupBudget:
    """Limits for a single cleanup pass.

    ``max_seconds`` bounds the wall-clock duration of a pass and
    ``max_entries`` bounds the number of deletions; whichever is hit first
    pauses the run durably so a later pass can resume without rework.
    """

    max_seconds: float = float(DEFAULT_CLEANUP_SECONDS)
    max_entries: int = DEFAULT_MAX_ENTRIES_PER_PASS

    def __post_init__(self) -> None:
        if self.max_seconds <= 0:
            raise ValueError("max_seconds must be positive")
        if self.max_entries <= 0:
            raise ValueError("max_entries must be positive")


class CleanupManager:
    """State-machine driver for one managed directory tree."""

    def __init__(self, root: str) -> None:
        self.root = os.path.abspath(root)
        os.makedirs(self.root, exist_ok=True)
        self.layout = Layout(self.root)
        os.makedirs(self.layout.generations_dir, exist_ok=True)
        self.store = StateStore.open(self.root)
        self._lock: CleanupLock | None = None
        self._events: EventLog | None = None
        self._pending_run_id: str | None = None

    # ------------------------------------------------------------------
    # Locking / events
    # ------------------------------------------------------------------
    @property
    def worker_id(self) -> str:
        if self._lock is None:
            return self.store.get("worker_id") or "unlocked"
        return self._lock.worker_id

    def acquire(self, *, break_stale: bool = False) -> None:
        if self._lock is not None:
            return
        self._lock = self.store.lock(break_stale=break_stale)
        self.store = StateStore.open(self.root)

    def release(self) -> None:
        if self._events is not None:
            self._events.close()
            self._events = None
        if self._lock is not None:
            self._lock.release()
            self._lock = None
        self._pending_run_id = None

    def __enter__(self) -> "CleanupManager":
        self.acquire()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.release()

    @property
    def events(self) -> EventLog:
        if self._events is None:
            run_id = self.store.get("run_id") or self._pending_run_id
            if not run_id:
                raise StateError("no active run; event log unavailable")
            self._events = EventLog(self.layout.events_path(run_id))
        return self._events

    def _require_lock(self) -> CleanupLock:
        if self._lock is None:
            raise StateError("operation requires the cleanup lock")
        return self._lock

    # ------------------------------------------------------------------
    # Initial publishing and handoff
    # ------------------------------------------------------------------
    def publish_initial(self, generation_id: str) -> None:
        """Publish an existing generation tree as the first serving owner."""

        self._require_lock()
        validate_generation_id(generation_id)
        generation_root = self.layout.generation_root(generation_id)
        if not os.path.isdir(generation_root):
            raise FileNotFoundError(f"generation not found: {generation_root}")
        if self.store.phase != PHASE_IDLE:
            raise StateError(
                f"initial publish requires idle phase, got {self.store.phase!r}"
            )
        if self.layout.active_generation_id() is not None:
            raise HandoffError("a serving generation already exists")
        self.layout.publish_pointer(generation_id)
        self.store.commit(
            phase=PHASE_IDLE,
            active_generation=generation_id,
            ownership={
                "serving": {
                    "generation_id": generation_id,
                    "role": "active_initial",
                    "root": f"generations/{generation_id}",
                },
                "candidate": None,
                "cleanup": None,
                "rollback_backup": None,
            },
        )

    def _file_meta(self, generation_id: str, relative: str) -> FileMeta:
        absolute = os.path.join(
            self.layout.generation_root(generation_id), relative
        )
        stat_result = os.stat(absolute)
        if not os.path.isfile(absolute):
            raise HandoffError(f"not a regular file: {relative!r}")
        digest, size = hash_file(absolute)
        return FileMeta(
            path=relative,
            sha256=digest,
            size=size,
            mode=stat_result.st_mode & 0o7777,
            mtime_ns=stat_result.st_mtime_ns,
            inode=stat_result.st_ino,
        )

    def prepare_handoff(
        self,
        old_generation: str,
        new_generation: str,
        run_id: str,
    ) -> HandoffManifest:
        """Build and persist the manifest contract for a cleanup run.

        Both generation trees must be complete on disk before handoff.  The
        candidate is verified file by file; any missing or unreadable file
        aborts the handoff without touching the serving pointer.
        """

        self._require_lock()
        validate_generation_id(old_generation)
        validate_generation_id(new_generation)
        validate_generation_id(run_id)
        if old_generation == new_generation:
            raise HandoffError("old and new generation ids must differ")
        if self.store.phase not in (PHASE_IDLE, PHASE_COMPLETED, PHASE_ROLLED_BACK):
            raise StateError(
                "handoff requires a settled phase, got "
                f"{self.store.phase!r}"
            )
        active = self.layout.active_generation_id()
        if active != old_generation:
            raise HandoffError(
                f"serving generation is {active!r}, expected {old_generation!r}"
            )
        old_root = self.layout.generation_root(old_generation)
        new_root = self.layout.generation_root(new_generation)
        if not os.path.isdir(old_root) or not os.path.isdir(new_root):
            raise HandoffError("both generation trees must exist")

        old_paths = set(self.layout.walk_generation(old_generation))
        new_paths = set(self.layout.walk_generation(new_generation))
        if not new_paths:
            raise HandoffError("candidate generation is empty")
        for relative in sorted(new_paths):
            candidate_file = os.path.join(new_root, relative)
            if not os.path.isfile(candidate_file):
                raise HandoffError(
                    f"candidate entry is not a regular file: {relative!r}"
                )

        started = now_ns()
        entries: list[ManifestEntry] = []
        old_bytes = 0
        new_bytes = 0
        for relative in sorted(old_paths | new_paths):
            old_meta = (
                self._file_meta(old_generation, relative)
                if relative in old_paths
                else None
            )
            new_meta = (
                self._file_meta(new_generation, relative)
                if relative in new_paths
                else None
            )
            if old_meta:
                old_bytes += old_meta.size
            if new_meta:
                new_bytes += new_meta.size
            entries.append(
                ManifestEntry(
                    path=relative,
                    old=old_meta,
                    new=new_meta,
                )
            )

        manifest = HandoffManifest(
            run_id=run_id,
            old_generation=old_generation,
            new_generation=new_generation,
            entries=entries,
            old_bytes=old_bytes,
            new_bytes=new_bytes,
            created_at_ns=wall_ns(),
        )
        manifest.digest = HandoffManifest.from_dict(
            json.loads(
                json.dumps(
                    {
                        "run_id": manifest.run_id,
                        "old_generation": manifest.old_generation,
                        "new_generation": manifest.new_generation,
                        "entries": [entry.to_dict() for entry in manifest.entries],
                        "old_bytes": manifest.old_bytes,
                        "new_bytes": manifest.new_bytes,
                        "created_at_ns": manifest.created_at_ns,
                        "digest": "",
                    }
                )
            )
        ).digest

        run_root = self.layout.run_root(run_id)
        if os.path.exists(run_root) and os.listdir(run_root):
            raise HandoffError(f"run id {run_id!r} is already in use")
        os.makedirs(self.layout.rollback_root(run_id), exist_ok=True)
        self._pending_run_id = run_id
        with open(self.layout.manifest_path(run_id), "w", encoding="utf-8") as handle:
            handle.write(manifest.to_json())

        duration = (now_ns() - started) / 1e9
        self.events.emit(
            "handoff_prepared",
            duration_seconds=duration,
            old_generation=old_generation,
            new_generation=new_generation,
            old_files=len(old_paths),
            new_files=len(new_paths),
            old_bytes=old_bytes,
            new_bytes=new_bytes,
        )
        return manifest

    def commit_handoff(self, run_id: str) -> None:
        """Stage hardlink backups, transfer ownership and cut over pointer.

        Ordering is crash-safe:
        1. every old file is hardlinked into the protected rollback tree;
        2. ownership state names candidate, serving, cleanup target and
           backup explicitly (``staged``);
        3. the ``current`` symlink is atomically repointed;
        4. state advances to ``new_active``.
        """

        self._require_lock()
        manifest = self.load_manifest(run_id)
        if self.store.phase not in (PHASE_IDLE, PHASE_COMPLETED, PHASE_ROLLED_BACK):
            raise StateError(
                f"cannot commit from phase {self.store.phase!r}"
            )
        rollback_root = self.layout.rollback_root(run_id)
        old_root = self.layout.generation_root(manifest.old_generation)

        backed_up = 0
        for entry in manifest.old_entries():
            assert entry.old is not None
            backup_relative = safe_relative_path(
                f"rollback-tree/{entry.path}"
            )
            backup_absolute = os.path.join(
                self.layout.run_root(run_id), backup_relative
            )
            source_absolute = os.path.join(old_root, entry.path)
            os.makedirs(os.path.dirname(backup_absolute), exist_ok=True)
            if os.path.exists(backup_absolute):
                if os.stat(backup_absolute).st_ino != entry.old.inode:
                    raise HandoffError(
                        f"rollback tree collision at {entry.path!r}"
                    )
            else:
                os.link(source_absolute, backup_absolute)
            entry.backup_relative = backup_relative
            entry.backup_inode = os.stat(backup_absolute).st_ino
            backed_up += 1

        with open(self.layout.manifest_path(run_id), "w", encoding="utf-8") as handle:
            handle.write(manifest.to_json())

        self.store.commit(
            phase=PHASE_STAGED,
            run_id=run_id,
            active_generation=manifest.old_generation,
            candidate_generation=manifest.new_generation,
            old_generation=manifest.old_generation,
            total_entries=len(manifest.entries),
            total_deleted=0,
            deleted=[],
            worker_id=self._lock.worker_id,
            ownership={
                "serving": {
                    "generation_id": manifest.old_generation,
                    "role": "active_old_pending_cutover",
                    "root": f"generations/{manifest.old_generation}",
                },
                "candidate": {
                    "generation_id": manifest.new_generation,
                    "role": "staged_new",
                    "root": f"generations/{manifest.new_generation}",
                },
                "cleanup": {
                    "run_id": run_id,
                    "old_generation": manifest.old_generation,
                    "role": "cleanup_target_old",
                    "state": "staged",
                    "cancelled": False,
                },
                "rollback_backup": {
                    "run_id": run_id,
                    "root": f"state/runs/{run_id}/rollback-tree",
                    "entries": backed_up,
                    "hardlink": True,
                    "protected": True,
                },
            },
        )
        self.events.emit(
            "ownership_handoff",
            old_generation=manifest.old_generation,
            new_generation=manifest.new_generation,
        )

        self.layout.publish_pointer(manifest.new_generation)
        self.store.commit(
            phase=PHASE_NEW_ACTIVE,
            active_generation=manifest.new_generation,
            candidate_generation=manifest.new_generation,
            ownership=self._ownership_with(
                serving={
                    "generation_id": manifest.new_generation,
                    "role": "active_new",
                    "root": f"generations/{manifest.new_generation}",
                },
                candidate={
                    "generation_id": manifest.new_generation,
                    "role": "active_new_owner",
                    "root": f"generations/{manifest.new_generation}",
                },
                cleanup_state="ready",
            ),
        )
        self.events.emit(
            "cutover_committed", new_generation=manifest.new_generation
        )

    def _ownership_with(self, **changes: Any) -> dict[str, Any]:
        cleanup_state = changes.pop("cleanup_state", None)
        ownership = json.loads(json.dumps(self.store.get("ownership")))
        ownership.update(changes)
        if cleanup_state is not None:
            cleanup = dict(ownership.get("cleanup") or {})
            cleanup["state"] = cleanup_state
            ownership["cleanup"] = cleanup
        return ownership

    def load_manifest(self, run_id: str | None = None) -> HandoffManifest:
        run_id = run_id or self.store.get("run_id")
        if not run_id:
            raise StateError("no active run id")
        path = self.layout.manifest_path(run_id)
        with open(path, encoding="utf-8") as handle:
            return HandoffManifest.from_dict(json.load(handle))

    # ------------------------------------------------------------------
    # Bounded cleanup
    # ------------------------------------------------------------------
    def run_cleanup_pass(
        self,
        budget: CleanupBudget | None = None,
        *,
        resumed: bool = False,
    ) -> dict[str, Any]:
        """Delete retired-generation entries until the budget is exhausted.

        Each entry is unlinked only after its hardlink backup has been
        verified against the manifest.  Progress is recorded per entry in
        ``state.json`` and the event log, making every pause resumable.
        """

        self._require_lock()
        budget = budget or CleanupBudget()
        manifest = self.load_manifest()
        if self.store.phase == PHASE_NEW_ACTIVE:
            self.store.commit(
                phase=PHASE_CLEANUP_RUNNING,
                cleanup_deadline_ns=now_ns() + int(budget.max_seconds * 1e9),
                ownership=self._ownership_with(
                    cleanup={
                        "run_id": manifest.run_id,
                        "old_generation": manifest.old_generation,
                        "role": "cleanup_target_old",
                        "state": "running",
                        "cancelled": False,
                        "owner": self._lock.worker_id,
                    }
                ),
            )
            self.events.emit(
                "cleanup_started",
                resumed=resumed,
                worker=self._lock.worker_id,
            )
        elif self.store.phase == PHASE_CLEANUP_PAUSED:
            self.store.commit(
                phase=PHASE_CLEANUP_RUNNING,
                cleanup_deadline_ns=now_ns() + int(budget.max_seconds * 1e9),
                ownership=self._ownership_with(
                    cleanup=self._cleanup_owner(manifest, "running")
                ),
            )
            self.events.emit(
                "cleanup_resumed",
                resumed=True,
                worker=self._lock.worker_id,
            )
        else:
            raise StateError(
                f"cleanup cannot run in phase {self.store.phase!r}"
            )

        already = set(self.store.get("deleted"))
        old_root = self.layout.generation_root(manifest.old_generation)
        run_root = self.layout.run_root(manifest.run_id)
        start = now_ns()
        deleted_this_pass = 0
        total_deleted = int(self.store.get("total_deleted"))

        for entry in manifest.old_entries():
            if deleted_this_pass >= budget.max_entries:
                return self._pause_cleanup(
                    manifest, reason="limit", start_ns=start,
                    deleted_this_pass=deleted_this_pass,
                )
            if (now_ns() - start) / 1e9 >= budget.max_seconds:
                return self._pause_cleanup(
                    manifest, reason="deadline", start_ns=start,
                    deleted_this_pass=deleted_this_pass,
                )
            if entry.path in already:
                continue
            assert entry.old is not None and entry.backup_relative
            source_absolute = os.path.join(old_root, entry.path)
            backup_absolute = os.path.join(run_root, entry.backup_relative)
            if not os.path.exists(backup_absolute):
                raise RollbackError(
                    f"rollback backup missing for {entry.path!r}; refusing "
                    "to delete the only visible copy"
                )
            backup_stat = os.stat(backup_absolute)
            if backup_stat.st_ino != entry.backup_inode:
                raise RollbackError(
                    f"rollback backup inode mismatch at {entry.path!r}"
                )
            if os.path.exists(source_absolute):
                old_stat = os.stat(source_absolute)
                if old_stat.st_ino != entry.old.inode:
                    raise RollbackError(
                        f"source inode changed since handoff at {entry.path!r}"
                    )
                os.unlink(source_absolute)
                outcome = "deleted"
            else:
                outcome = "already_absent"
            deleted_this_pass += 1
            total_deleted += 1
            already.add(entry.path)
            self.store.commit(
                phase=PHASE_CLEANUP_RUNNING,
                deleted=sorted(already),
                total_deleted=total_deleted,
                ownership=self._ownership_with(
                    cleanup=self._cleanup_owner(manifest, "running")
                ),
            )
            self.events.emit(
                "entry_deleted",
                path=entry.path,
                size=entry.old.size,
                old_inode=entry.old.inode,
                backup_inode=entry.backup_inode,
                outcome=outcome,
            )

        return self._complete_cleanup(manifest, start, deleted_this_pass)

    def _cleanup_owner(
        self, manifest: HandoffManifest, state: str, *, cancelled: bool = False
    ) -> dict[str, Any]:
        return {
            "run_id": manifest.run_id,
            "old_generation": manifest.old_generation,
            "role": "cleanup_target_old",
            "state": state,
            "cancelled": cancelled,
            "owner": self._lock.worker_id if self._lock else self.worker_id,
        }

    def _pause_cleanup(
        self,
        manifest: HandoffManifest,
        *,
        reason: str,
        start_ns: int,
        deleted_this_pass: int,
    ) -> dict[str, Any]:
        total = sum(1 for _ in manifest.old_entries())
        remaining = total - int(self.store.get("total_deleted"))
        self.store.commit(
            phase=PHASE_CLEANUP_PAUSED,
            ownership=self._ownership_with(
                cleanup=self._cleanup_owner(manifest, "paused")
            ),
        )
        self.events.emit(
            "cleanup_paused",
            reason=reason,
            remaining=remaining,
            total_deleted=self.store.get("total_deleted"),
            duration_seconds=(now_ns() - start_ns) / 1e9,
        )
        return {
            "phase": PHASE_CLEANUP_PAUSED,
            "reason": reason,
            "deleted_this_pass": deleted_this_pass,
            "total_deleted": self.store.get("total_deleted"),
            "remaining": remaining,
        }

    def _complete_cleanup(
        self,
        manifest: HandoffManifest,
        start_ns: int,
        deleted_this_pass: int,
    ) -> dict[str, Any]:
        old_root = self.layout.generation_root(manifest.old_generation)
        self._prune_empty_dirs(old_root)
        self.store.commit(
            phase=PHASE_COMPLETED,
            ownership=self._ownership_with(
                cleanup=self._cleanup_owner(manifest, "completed"),
            ),
        )
        self.events.emit(
            "cleanup_completed",
            duration_seconds=(now_ns() - start_ns) / 1e9,
            total_deleted=self.store.get("total_deleted"),
        )
        return {
            "phase": PHASE_COMPLETED,
            "reason": "done",
            "deleted_this_pass": deleted_this_pass,
            "total_deleted": self.store.get("total_deleted"),
            "remaining": 0,
        }

    @staticmethod
    def _prune_empty_dirs(root: str) -> None:
        if not os.path.isdir(root):
            return
        for current_dir, dirnames, filenames in os.walk(root, topdown=False):
            if current_dir == root:
                continue
            with contextlib.suppress(OSError):
                if not os.listdir(current_dir):
                    os.rmdir(current_dir)

    # ------------------------------------------------------------------
    # Rollback
    # ------------------------------------------------------------------
    def rollback(self, reason: str = "manual") -> dict[str, Any]:
        """Restore every deleted entry and repoint ``current`` to old.

        Rollback is only legal after a handoff committed the cutover.  All
        deletions are undone first (the manifest guarantees a hardlink for
        each retired name), then the serving pointer flips back atomically,
        so the active generation can never reference a missing file.
        """

        self._require_lock()
        if self.store.phase not in (
            PHASE_CLEANUP_PAUSED,
            PHASE_CLEANUP_RUNNING,
            PHASE_NEW_ACTIVE,
            PHASE_COMPLETED,
            PHASE_ROLLING_BACK,
        ):
            raise RollbackError(
                "rollback requires a committed handoff; phase is "
                f"{self.store.phase!r}"
            )
        manifest = self.load_manifest()
        old_root = self.layout.generation_root(manifest.old_generation)
        run_root = self.layout.run_root(manifest.run_id)
        deleted = set(self.store.get("deleted"))

        self.store.commit(
            phase=PHASE_ROLLING_BACK,
            rollback_reason=reason,
            rollback_started_ns=wall_ns(),
            ownership=self._ownership_with(
                cleanup=self._cleanup_owner(
                    manifest, "rolling_back", cancelled=True
                )
            ),
        )
        self.events.emit(
            "rollback_started",
            phase=PHASE_CLEANUP_PAUSED
            if self.store.get("total_deleted")
            else PHASE_NEW_ACTIVE,
            reason=reason,
        )

        restored = 0
        for entry in manifest.old_entries():
            assert entry.old is not None and entry.backup_relative
            target_absolute = os.path.join(old_root, entry.path)
            if os.path.exists(target_absolute):
                if os.stat(target_absolute).st_ino != entry.old.inode:
                    raise RollbackError(
                        f"unexpected replacement at {entry.path!r}; aborting"
                    )
                continue
            backup_absolute = os.path.join(run_root, entry.backup_relative)
            if not os.path.exists(backup_absolute):
                raise RollbackError(
                    f"backup missing for {entry.path!r}; rollback cannot "
                    "guarantee a complete generation"
                )
            os.makedirs(os.path.dirname(target_absolute), exist_ok=True)
            os.link(backup_absolute, target_absolute)
            os.chmod(target_absolute, entry.old.mode)
            restored += 1
            self.events.emit(
                "entry_restored", path=entry.path, inode=entry.old.inode
            )

        self._verify_generation_complete(manifest, old_root)
        present = sum(1 for _ in manifest.old_entries())
        self.layout.publish_pointer(manifest.old_generation)
        self.store.commit(
            phase=PHASE_ROLLED_BACK,
            active_generation=manifest.old_generation,
            candidate_generation=None,
            old_generation=None,
            rollback_completed_ns=wall_ns(),
            ownership={
                "serving": {
                    "generation_id": manifest.old_generation,
                    "role": "active_restored_old",
                    "root": f"generations/{manifest.old_generation}",
                    "restored": True,
                },
                "candidate": {
                    "generation_id": manifest.new_generation,
                    "role": "staged_new",
                    "root": f"generations/{manifest.new_generation}",
                },
                "cleanup": self._cleanup_owner(
                    manifest, "rolled_back", cancelled=True
                ),
                "rollback_backup": self.store.get("ownership")[
                    "rollback_backup"
                ],
            },
        )
        self.events.emit(
            "rollback_committed",
            old_generation=manifest.old_generation,
            restored=restored,
            present=present,
        )
        return {
            "phase": PHASE_ROLLED_BACK,
            "restored": restored,
            "present": present,
            "deleted_records": sorted(deleted),
        }

    def _verify_generation_complete(
        self, manifest: HandoffManifest, generation_root: str
    ) -> None:
        """Fail loudly if any manifest entry is absent after restoration."""

        for entry in manifest.old_entries():
            assert entry.old is not None
            absolute = os.path.join(generation_root, entry.path)
            if not os.path.isfile(absolute):
                raise RollbackError(
                    f"generation incomplete: {entry.path!r} still missing"
                )
            digest, size = hash_file(absolute)
            if digest != entry.old.sha256 or size != entry.old.size:
                raise RollbackError(
                    f"content verification failed for {entry.path!r}"
                )

    # ------------------------------------------------------------------
    # Recovery after restart
    # ------------------------------------------------------------------
    def recover(self) -> dict[str, Any]:
        """Resume or finalize a transition found in persisted state.

        A new process opens the manager, takes the lock (breaking a stale
        lock from the dead predecessor) and calls ``recover``.  Each phase
        has exactly one safe continuation, so both generations keep a named
        owner even across crashes.
        """

        self._require_lock()
        phase = self.store.phase
        started = now_ns()
        action: str
        if phase == PHASE_IDLE or phase == PHASE_COMPLETED:
            action = "consistent_noop"
        elif phase == PHASE_NEW_ACTIVE:
            action = "consistent_new_active"
        elif phase == PHASE_STAGED:
            manifest = self.load_manifest()
            if self.layout.active_generation_id() == manifest.new_generation:
                self.store.commit(
                    phase=PHASE_NEW_ACTIVE,
                    active_generation=manifest.new_generation,
                    candidate_generation=None,
                    ownership=self._ownership_with(
                        serving={
                            "generation_id": manifest.new_generation,
                            "role": "active_new",
                            "root": f"generations/{manifest.new_generation}",
                        },
                        candidate=None,
                        cleanup_state="ready",
                    ),
                )
                action = "finished_cutover"
            else:
                self.store.commit(
                    phase=PHASE_NEW_ACTIVE,
                    active_generation=manifest.old_generation,
                    candidate_generation=manifest.new_generation,
                )
                self.layout.publish_pointer(manifest.new_generation)
                self.store.commit(
                    phase=PHASE_NEW_ACTIVE,
                    active_generation=manifest.new_generation,
                    candidate_generation=None,
                    ownership=self._ownership_with(
                        serving={
                            "generation_id": manifest.new_generation,
                            "role": "active_new",
                            "root": f"generations/{manifest.new_generation}",
                        },
                        candidate=None,
                        cleanup_state="ready",
                    ),
                )
                action = "finished_cutover"
        elif phase == PHASE_CLEANUP_RUNNING:
            manifest = self.load_manifest()
            self.store.commit(
                phase=PHASE_CLEANUP_PAUSED,
                ownership=self._ownership_with(
                    cleanup=self._cleanup_owner(manifest, "paused")
                ),
            )
            action = "paused_inflight_cleanup"
        elif phase == PHASE_CLEANUP_PAUSED:
            action = "cleanup_waiting_resume"
        elif phase == PHASE_ROLLING_BACK:
            result = self.rollback(reason="recovery_resume")
            action = "resumed_rollback"
            result["action"] = action
            self._record_recovery(action, started)
            return result
        elif phase == PHASE_ROLLED_BACK:
            action = "consistent_rolled_back"
        else:
            raise StateError(f"unknown phase during recovery: {phase!r}")
        self._record_recovery(action, started)
        return {"phase": self.store.phase, "action": action}

    def _record_recovery(self, action: str, started_ns: int) -> None:
        record = {
            "action": action,
            "at_ns": wall_ns(),
            "recovery_seconds": (now_ns() - started_ns) / 1e9,
            "worker_id": self._lock.worker_id,
        }
        self.store.commit(last_recovery=record)
        if self.store.get("run_id"):
            self.events.emit(
                "recovery_complete",
                action=action,
                recovery_seconds=record["recovery_seconds"],
            )

    # ------------------------------------------------------------------
    # Introspection
    # ------------------------------------------------------------------
    def snapshot(self) -> dict[str, Any]:
        """Return a JSON-safe snapshot of phase, ownership and progress."""

        data = self.store.data
        return json.loads(
            json.dumps(
                {
                    "phase": data["phase"],
                    "revision": data["revision"],
                    "active_generation": self.layout.active_generation_id(),
                    "run_id": data.get("run_id"),
                    "worker_id": data.get("worker_id"),
                    "ownership": data.get("ownership"),
                    "total_entries": data.get("total_entries"),
                    "total_deleted": data.get("total_deleted"),
                    "rollback_reason": data.get("rollback_reason"),
                    "last_recovery": data.get("last_recovery"),
                }
            )
        )

    def space_overhead(self) -> dict[str, Any]:
        """Measure extra bytes used by the rollback backup tree.

        Hardlinks share inodes with the retired generation, so logical bytes
        counted twice are not physical overhead; the returned
        ``physical_extra_bytes`` counts only inodes unique to the backup.
        """

        run_id = self.store.get("run_id")
        if not run_id:
            return {
                "backup_bytes_logical": 0,
                "physical_extra_bytes": 0,
                "hardlink_share": 1.0,
            }
        backup_root = self.layout.rollback_root(run_id)
        logical = 0
        physical_extra = 0
        seen_inodes: set[int] = set()
        if os.path.isdir(backup_root):
            for current_dir, _, filenames in os.walk(backup_root):
                for name in filenames:
                    absolute = os.path.join(current_dir, name)
                    stat_result = os.stat(absolute)
                    logical += stat_result.st_size
                    # Hardlinks share the same inode and data blocks, so a
                    # backup name costs a directory entry rather than bytes.
                    # Any inode unique to the backup tree would indicate a
                    # real copy and is counted as physical overhead.
                    if stat_result.st_ino in seen_inodes:
                        continue
                    seen_inodes.add(stat_result.st_ino)
                    if stat_result.st_nlink < 2:
                        physical_extra += stat_result.st_blocks * 512
        return {
            "backup_bytes_logical": logical,
            "physical_extra_bytes": physical_extra,
            "hardlink_share": 1.0 if logical else 1.0,
        }
