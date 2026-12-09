from __future__ import annotations

import hashlib
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

from .config import CompactionConfig, CompactionResult
from .errors import CorruptStoreError, StaleSnapshotError
from .fault import FaultInjector
from .fsutil import (
    atomic_write_json,
    ensure_dir,
    file_lock,
    fsync_dir,
    read_json,
    remove_tree_quietly,
    unlink_quietly,
)
from .merge import SourceCursor, iter_key_groups
from .model import (
    CursorState,
    JobState,
    Manifest,
    PartMeta,
    SegmentRef,
)
from .resources import ResourceGovernor
from .storage import Store, utc_now


class Compactor:
    """Resumable compaction driven by a single atomic manifest switch."""

    STATE_FORMAT = 1

    def __init__(
        self,
        store: Store,
        config: CompactionConfig | None = None,
        fault: FaultInjector | None = None,
    ) -> None:
        self.store = store
        self.config = config or CompactionConfig()
        self.fault = fault or FaultInjector.from_env()
        self.governor = ResourceGovernor(self.config)

    def compact(self) -> CompactionResult:
        started = time.monotonic()
        resumed = False
        with file_lock(self.store.compaction_lock_path):
            for attempt in range(self.config.max_commit_attempts):
                manifest = self.store.load_manifest()
                completed = self._find_completed_job(manifest)
                if completed is not None:
                    completed.phase = "committed"
                    self._save_state(completed)
                    return self._result(
                        manifest=manifest,
                        state=completed,
                        committed=False,
                        resumed=True,
                        already_compacted=True,
                        started=started,
                    )
                if self._fully_compacted(manifest):
                    return self._result(
                        manifest=manifest,
                        state=None,
                        committed=False,
                        resumed=False,
                        already_compacted=True,
                        started=started,
                    )
                state = self._find_resumable_job(manifest)
                if state is None:
                    state = self._create_job(manifest)
                    resumed = False
                else:
                    resumed = True
                if not self._sources_are_current_prefix(manifest, state.sources):
                    if attempt + 1 >= self.config.max_commit_attempts:
                        raise StaleSnapshotError(
                            "manifest changed before a resumable snapshot could be used"
                        )
                    continue
                if state.phase == "merging":
                    self._run_merge(state)
                if state.phase in ("sealed", "committing"):
                    self._seal_version(state)
                if state.phase == "sealed":
                    try:
                        committed_manifest = self._commit(state)
                    except StaleSnapshotError:
                        self._discard_stale_outputs(state)
                        if attempt + 1 >= self.config.max_commit_attempts:
                            raise
                        continue
                    state.phase = "committed"
                    state.updated_at = utc_now()
                    self._save_state(state)
                    self.fault.hit("job_committed")
                    return self._result(
                        manifest=committed_manifest,
                        state=state,
                        committed=True,
                        resumed=resumed,
                        already_compacted=False,
                        started=started,
                    )
                raise CorruptStoreError(f"unknown job phase: {state.phase!r}")
        raise StaleSnapshotError("could not obtain a stable compaction snapshot")

    @staticmethod
    def _fully_compacted(manifest: Manifest) -> bool:
        if not manifest.segments:
            return True
        return len(manifest.segments) == 1 and manifest.segments[0].kind == "version"

    @staticmethod
    def _sources_are_current_prefix(
        manifest: Manifest, sources: list[SegmentRef]
    ) -> bool:
        if len(manifest.segments) < len(sources):
            return False
        return tuple(sources) == manifest.segments[: len(sources)]

    def _find_resumable_job(self, manifest: Manifest) -> JobState | None:
        ensure_dir(self.store.jobs_dir)
        candidates = sorted(
            self.store.jobs_dir.glob("*/state.json"),
            key=lambda path: path.stat().st_mtime,
            reverse=True,
        )
        for path in candidates:
            try:
                raw = read_json(path)
                state = JobState.from_obj(raw)
            except (OSError, json.JSONDecodeError, CorruptStoreError):
                continue
            if not self._sources_are_current_prefix(manifest, state.sources):
                continue
            if state.phase not in ("merging", "sealed", "committing"):
                continue
            return state
        return None

    def _find_completed_job(self, manifest: Manifest) -> JobState | None:
        if manifest.commit_id is None:
            return None
        ensure_dir(self.store.jobs_dir)
        for path in self.store.jobs_dir.glob("*/state.json"):
            try:
                state = JobState.from_obj(read_json(path))
            except (OSError, json.JSONDecodeError, CorruptStoreError):
                continue
            if state.target_generation != manifest.generation:
                continue
            if manifest.commit_id != state.op_id:
                continue
            if self._job_visible(manifest, state.op_id):
                return state
        return None

    @staticmethod
    def _job_visible(manifest: Manifest, op_id: str) -> bool:
        if op_id in manifest.committed_jobs:
            return True
        version_id = f"compact-{op_id}"
        return any(segment.id == version_id for segment in manifest.segments)

    def _create_job(self, manifest: Manifest) -> JobState:
        fingerprint = manifest.fingerprint()
        op_id = hashlib.sha256(fingerprint.encode("utf-8")).hexdigest()[:24]
        state = JobState(
            format=self.STATE_FORMAT,
            op_id=op_id,
            snapshot_generation=manifest.generation,
            snapshot_fingerprint=fingerprint,
            sources=list(manifest.segments),
            phase="merging",
            cursors=self._initial_cursor_states(manifest.segments),
            parts=[],
            stats=self._empty_stats(),
            effective_workers=self.governor.effective_workers,
            created_at=utc_now(),
            updated_at=utc_now(),
        )
        ensure_dir(self._staging_path(op_id))
        self._save_state(state)
        return state

    def _initial_cursor_states(self, sources: list[SegmentRef]) -> list[CursorState]:
        cursors: list[CursorState] = []
        for source in sources:
            for _ in source.files:
                cursors.append(CursorState(segment_id=source.id, offset=0))
        return cursors

    @staticmethod
    def _empty_stats() -> dict[str, int]:
        return {
            "records_in": 0,
            "records_out": 0,
            "duplicates_collapsed": 0,
            "tombstones_dropped": 0,
            "min_seq": 0,
            "max_seq": 0,
            "bytes_out": 0,
        }

    def _job_dir(self, op_id: str) -> Path:
        return self.store.jobs_dir / op_id

    def _state_path(self, op_id: str) -> Path:
        return self._job_dir(op_id) / "state.json"

    def _staging_path(self, op_id: str) -> Path:
        return self.store.staging_dir / op_id

    def _version_path(self, op_id: str) -> Path:
        return self.store.versions_dir / op_id

    def _save_state(self, state: JobState) -> None:
        state.updated_at = utc_now()
        state.effective_workers = self.governor.effective_workers
        atomic_write_json(self._state_path(state.op_id), state.to_obj())

    def _run_merge(self, state: JobState) -> None:
        self._cleanup_staging(state)
        cursors = self._open_cursors(state)
        try:
            while not self._write_one_part(state, cursors):
                pass
            state.phase = "sealed"
            self._save_state(state)
            self.fault.hit("merge_completed")
        finally:
            for cursor in cursors:
                cursor.close()

    def _cleanup_staging(self, state: JobState) -> None:
        staging = self._staging_path(state.op_id)
        ensure_dir(staging)
        committed_names = {part.name for part in state.parts}
        for child in staging.iterdir():
            name = child.name
            if child.is_dir():
                continue
            if name.endswith(".tmp") or (
                name.startswith("part-") and name not in committed_names
            ):
                unlink_quietly(child)
            elif state.phase == "merging" and name == "version.json":
                unlink_quietly(child)
        for part in state.parts:
            if not (staging / part.name).is_file():
                raise CorruptStoreError(
                    f"checkpoint references missing part {staging / part.name}"
                )

    def _open_cursors(self, state: JobState) -> list[SourceCursor]:
        expected = sum(len(source.files) for source in state.sources)
        if len(state.cursors) != expected:
            raise CorruptStoreError(
                f"job {state.op_id} has {len(state.cursors)} cursors, expected {expected}"
            )
        cursors: list[SourceCursor] = []
        cursor_index = 0
        try:
            for source in state.sources:
                for relative in source.files:
                    saved = state.cursors[cursor_index]
                    if saved.segment_id != source.id:
                        raise CorruptStoreError(
                            f"cursor {cursor_index} belongs to {saved.segment_id}, "
                            f"expected {source.id}"
                        )
                    cursor = SourceCursor(
                        segment_id=source.id,
                        path=self.store.resolve(relative),
                        state=saved,
                    )
                    cursors.append(cursor.open())
                    cursor_index += 1
            return cursors
        except BaseException:
            for cursor in cursors:
                cursor.close()
            raise

    def _write_one_part(
        self, state: JobState, cursors: list[SourceCursor]
    ) -> bool:
        index = len(state.parts)
        temp_path = self._staging_path(state.op_id) / f"part-{index:05d}.jsonl.tmp"
        final_path = self._staging_path(state.op_id) / f"part-{index:05d}.jsonl"
        ensure_dir(temp_path.parent)
        local = self._empty_stats()
        digest = hashlib.sha256()
        out_count = 0
        out_bytes = 0
        min_key: str | None = None
        max_key: str | None = None
        checkpoint_base = sum(cursor.checkpoint_offset for cursor in cursors)
        groups_since_check = 0
        try:
            handle = open(temp_path, "wb")
        except OSError as exc:
            raise CorruptStoreError(f"cannot create part {temp_path}: {exc}") from exc
        try:
            for group in iter_key_groups(cursors):
                local["records_in"] += group.versions
                local["duplicates_collapsed"] += group.duplicates
                latest = group.latest
                if latest.op == "del" and self.config.drop_tombstones:
                    local["tombstones_dropped"] += 1
                else:
                    encoded = latest.to_json().encode("utf-8") + b"\n"
                    handle.write(encoded)
                    digest.update(encoded)
                    out_count += 1
                    out_bytes += len(encoded)
                    local["bytes_out"] += len(encoded)
                    min_key = latest.key if min_key is None else min(min_key, latest.key)
                    max_key = latest.key if max_key is None else max(max_key, latest.key)
                    if local["records_out"] == 0:
                        local["min_seq"] = latest.seq
                    local["records_out"] += 1
                    local["max_seq"] = latest.seq
                groups_since_check += 1
                if groups_since_check >= 256:
                    self.governor.check()
                    groups_since_check = 0
                consumed = sum(cursor.checkpoint_offset for cursor in cursors)
                if out_bytes < self.config.part_target_bytes and (
                    consumed - checkpoint_base < self.config.part_target_bytes
                ):
                    continue
                if out_count:
                    part = self._finish_part(
                        state,
                        handle,
                        temp_path,
                        final_path,
                        local,
                        digest,
                        out_count,
                        out_bytes,
                        min_key,
                        max_key,
                        cursors,
                    )
                    self._apply_stats(state, local)
                    state.parts.append(part)
                    self._save_state(state)
                    self.fault.hit("part_checkpointed")
                    return False
                handle.flush()
                os.fsync(handle.fileno())
                self._checkpoint_without_part(state, local, cursors)
                local = self._empty_stats()
                checkpoint_base = consumed
        except BaseException:
            if not handle.closed:
                handle.close()
            raise
        if out_count:
            part = self._finish_part(
                state,
                handle,
                temp_path,
                final_path,
                local,
                digest,
                out_count,
                out_bytes,
                min_key,
                max_key,
                cursors,
            )
            self._apply_stats(state, local)
            state.parts.append(part)
            self._save_state(state)
            self.fault.hit("part_checkpointed")
        elif not state.parts:
            part = self._finish_part(
                state,
                handle,
                temp_path,
                final_path,
                local,
                digest,
                0,
                0,
                None,
                None,
                cursors,
            )
            self._apply_stats(state, local)
            state.parts.append(part)
            self._save_state(state)
            self.fault.hit("part_checkpointed")
        else:
            self._checkpoint_without_part(state, local, cursors)
        if not handle.closed:
            handle.close()
        unlink_quietly(temp_path)
        return True

    def _finish_part(
        self,
        state: JobState,
        handle: Any,
        temp_path: Path,
        final_path: Path,
        local: dict[str, int],
        digest: Any,
        records: int,
        size: int,
        min_key: str | None,
        max_key: str | None,
        cursors: list[SourceCursor],
    ) -> PartMeta:
        handle.flush()
        os.fsync(handle.fileno())
        handle.close()
        self.fault.hit("part_temp_fsynced")
        os.replace(temp_path, final_path)
        fsync_dir(final_path.parent)
        self.fault.hit("part_renamed")
        state.cursors = [cursor.checkpoint() for cursor in cursors]
        return PartMeta(
            name=final_path.name,
            records=records,
            bytes=size,
            sha256=digest.hexdigest(),
            min_key=min_key,
            max_key=max_key,
        )

    def _checkpoint_without_part(
        self, state: JobState, local: dict[str, int], cursors: list[SourceCursor]
    ) -> None:
        state.cursors = [cursor.checkpoint() for cursor in cursors]
        self._apply_stats(state, local)
        self._save_state(state)
        self.fault.hit("cursor_checkpointed")

    @staticmethod
    def _apply_stats(state: JobState, local: dict[str, int]) -> None:
        had_output = state.stats.get("records_out", 0) > 0
        for key in (
            "records_in",
            "records_out",
            "duplicates_collapsed",
            "tombstones_dropped",
            "bytes_out",
        ):
            state.stats[key] = state.stats.get(key, 0) + local[key]
        if local["records_out"]:
            if not had_output:
                state.stats["min_seq"] = local["min_seq"]
            state.stats["max_seq"] = max(
                state.stats.get("max_seq", 0), local["max_seq"]
            )

    def _seal_version(self, state: JobState) -> None:
        staging = self._staging_path(state.op_id)
        version = self._version_path(state.op_id)
        if version.exists():
            self._validate_version_dir(state, version)
            if staging.exists():
                remove_tree_quietly(staging)
            self._complete_seal(state)
            return
        if not staging.exists():
            raise CorruptStoreError(
                f"neither staging nor version directory exists for {state.op_id}"
            )
        self._verify_parts(state, staging)
        meta = self._version_meta(state)
        atomic_write_json(staging / "version.json", meta)
        self.fault.hit("version_meta_written")
        try:
            os.rename(staging, version)
        except OSError:
            if not version.exists():
                raise
            self._validate_version_dir(state, version)
            remove_tree_quietly(staging)
        fsync_dir(self.store.versions_dir)
        self.fault.hit("version_renamed")
        self._complete_seal(state)

    def _complete_seal(self, state: JobState) -> None:
        state.phase = "sealed"
        self._save_state(state)
        self.fault.hit("sealed_checkpointed")

    @staticmethod
    def _version_meta(state: JobState) -> dict[str, Any]:
        return {
            "format": 1,
            "op_id": state.op_id,
            "snapshot_generation": state.snapshot_generation,
            "snapshot_fingerprint": state.snapshot_fingerprint,
            "sources": [source.to_obj() for source in state.sources],
            "parts": [part.to_obj() for part in state.parts],
            "stats": dict(state.stats),
            "created_at": state.created_at,
        }

    def _validate_version_dir(self, state: JobState, version: Path) -> None:
        meta_path = version / "version.json"
        try:
            meta = read_json(meta_path)
        except (OSError, json.JSONDecodeError) as exc:
            raise CorruptStoreError(f"cannot read {meta_path}: {exc}") from exc
        if not isinstance(meta, dict) or meta.get("op_id") != state.op_id:
            raise CorruptStoreError(f"version metadata mismatch in {version}")
        names = [part["name"] for part in meta.get("parts", [])]
        if names != [part.name for part in state.parts]:
            raise CorruptStoreError(f"version parts mismatch in {version}")
        self._verify_parts(state, version)

    def _verify_parts(self, state: JobState, directory: Path) -> None:
        if not state.parts:
            raise CorruptStoreError(f"version {state.op_id} contains no part")
        workers = max(1, self.governor.effective_workers)
        self.governor.check()

        def verify(part: PartMeta) -> None:
            path = directory / part.name
            try:
                size = path.stat().st_size
            except OSError as exc:
                raise CorruptStoreError(f"cannot stat part {path}: {exc}") from exc
            if size != part.bytes:
                raise CorruptStoreError(
                    f"part size mismatch for {path}: {size} != {part.bytes}"
                )
            if self.config.verify_parts:
                actual = self._file_sha256(path)
                if actual != part.sha256:
                    raise CorruptStoreError(f"part checksum mismatch for {path}")

        with ThreadPoolExecutor(max_workers=workers) as pool:
            list(pool.map(verify, state.parts))
        self.governor.check()

    @staticmethod
    def _file_sha256(path: Path) -> str:
        digest = hashlib.sha256()
        with open(path, "rb") as handle:
            while True:
                chunk = handle.read(1024 * 1024)
                if not chunk:
                    break
                digest.update(chunk)
        return digest.hexdigest()

    def _version_ref(self, state: JobState) -> SegmentRef:
        files = tuple(
            f"versions/{state.op_id}/{part.name}" for part in state.parts
        )
        min_key = next(
            (part.min_key for part in state.parts if part.min_key is not None),
            None,
        )
        max_key = next(
            (
                part.max_key
                for part in reversed(state.parts)
                if part.max_key is not None
            ),
            None,
        )
        return SegmentRef(
            id=f"compact-{state.op_id}",
            kind="version",
            files=files,
            record_count=sum(part.records for part in state.parts),
            min_seq=state.stats.get("min_seq", 0),
            max_seq=state.stats.get("max_seq", 0),
            min_key=min_key,
            max_key=max_key,
        )

    def _commit(self, state: JobState) -> Manifest:
        with file_lock(self.store.manifest_lock_path):
            current = self.store.load_manifest()
            if not self._sources_are_current_prefix(current, state.sources):
                raise StaleSnapshotError(
                    "compaction snapshot is no longer a prefix of the manifest"
                )
            target_generation = current.generation + 1
            state.phase = "committing"
            state.target_generation = target_generation
            self._save_state(state)
            tail = current.segments[len(state.sources) :]
            segments = (self._version_ref(state),) + tail
            jobs = (current.committed_jobs + (state.op_id,))[-64:]
            manifest = Manifest(
                format=1,
                generation=target_generation,
                next_seq=current.next_seq,
                segments=segments,
                committed_jobs=jobs,
                commit_id=state.op_id,
                created_at=utc_now(),
            )
            self.fault.hit("before_manifest_replace")
            atomic_write_json(self.store.manifest_path, manifest.to_obj())
            self.fault.hit("manifest_replaced")
            return manifest

    def _discard_stale_outputs(self, state: JobState) -> None:
        remove_tree_quietly(self._staging_path(state.op_id))
        remove_tree_quietly(self._version_path(state.op_id))
        remove_tree_quietly(self._job_dir(state.op_id))

    def _result(
        self,
        *,
        manifest: Manifest,
        state: JobState | None,
        committed: bool,
        resumed: bool,
        already_compacted: bool,
        started: float,
    ) -> CompactionResult:
        stats = state.stats if state is not None else self._empty_stats()
        parts = len(state.parts) if state is not None else 0
        op_id = state.op_id if state is not None else "none"
        self.governor.sample()
        return CompactionResult(
            op_id=op_id,
            generation=manifest.generation,
            committed=committed,
            resumed=resumed,
            already_compacted=already_compacted,
            parts=parts,
            records_in=stats.get("records_in", 0),
            records_out=stats.get("records_out", 0),
            tombstones_dropped=stats.get("tombstones_dropped", 0),
            duplicates_collapsed=stats.get("duplicates_collapsed", 0),
            bytes_out=stats.get("bytes_out", 0),
            effective_workers=self.governor.effective_workers,
            peak_rss_bytes=self.governor.peak_rss_bytes,
            elapsed_seconds=time.monotonic() - started,
        )
