from __future__ import annotations

import json
import os
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable, Iterator

from .errors import CorruptStoreError, MissingSegmentError
from .fsutil import (
    atomic_write_json,
    ensure_dir,
    file_lock,
    fsync_dir,
    read_json,
    unlink_quietly,
)
from .merge import SourceCursor, iter_key_groups
from .model import CursorState, Manifest, Record, SegmentRef


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


class Store:
    def __init__(self, root: str | Path, *, create: bool = False) -> None:
        self.root = Path(root)
        self.manifest_path = self.root / "manifest.json"
        self.manifest_lock_path = self.root / ".manifest.lock"
        self.compaction_lock_path = self.root / ".compaction.lock"
        self.segments_dir = self.root / "segments"
        self.staging_dir = self.root / "staging"
        self.versions_dir = self.root / "versions"
        self.jobs_dir = self.root / "jobs"
        if create:
            self.initialize()
        elif not self.manifest_path.is_file():
            raise CorruptStoreError(f"manifest does not exist: {self.manifest_path}")

    def initialize(self) -> None:
        ensure_dir(self.root)
        for directory in (
            self.segments_dir,
            self.staging_dir,
            self.versions_dir,
            self.jobs_dir,
        ):
            ensure_dir(directory)
        with file_lock(self.manifest_lock_path):
            if not self.manifest_path.exists():
                atomic_write_json(self.manifest_path, Manifest.empty().to_obj())
            else:
                self.load_manifest()

    def load_manifest(self) -> Manifest:
        try:
            manifest = Manifest.from_obj(read_json(self.manifest_path))
        except FileNotFoundError as exc:
            raise CorruptStoreError(f"manifest does not exist: {self.manifest_path}") from exc
        except json.JSONDecodeError as exc:
            raise CorruptStoreError(f"manifest is not valid JSON: {exc}") from exc
        self._validate_manifest(manifest)
        return manifest

    def _validate_manifest(self, manifest: Manifest) -> None:
        seen: set[str] = set()
        for segment in manifest.segments:
            if segment.id in seen:
                raise CorruptStoreError(f"duplicate segment id: {segment.id}")
            seen.add(segment.id)
            for relative in segment.files:
                path = self.resolve(relative)
                if not path.is_file():
                    raise MissingSegmentError(f"missing segment file: {relative}")

    def resolve(self, relative: str) -> Path:
        path = (self.root / relative).resolve()
        root = self.root.resolve()
        try:
            path.relative_to(root)
        except ValueError as exc:
            raise CorruptStoreError(f"path escapes store root: {relative}") from exc
        return path

    def snapshot(self) -> "Snapshot":
        return Snapshot(self, self.load_manifest())

    def put(self, key: str, value: str) -> SegmentRef:
        return self.write_batch([(key, value)])

    def delete(self, key: str) -> SegmentRef:
        return self.write_batch([(key, None)])

    def write_batch(
        self, changes: Iterable[tuple[str, str | None]]
    ) -> SegmentRef:
        changes = list(changes)
        if not changes:
            raise ValueError("write_batch requires at least one change")
        with file_lock(self.manifest_lock_path):
            manifest = self.load_manifest()
            records: list[Record] = []
            seq = manifest.next_seq
            for key, value in changes:
                records.append(
                    Record(
                        key=key,
                        seq=seq,
                        op="put" if value is not None else "del",
                        value=value,
                    )
                )
                seq += 1
            records.sort(key=lambda record: (record.key, record.seq))
            ref = self._write_log_segment(records)
            self._publish_segments(manifest, manifest.segments + (ref,), next_seq=seq)
            return ref

    def append_records(self, records: Iterable[Record]) -> SegmentRef:
        records = list(records)
        if not records:
            raise ValueError("append_records requires at least one record")
        with file_lock(self.manifest_lock_path):
            manifest = self.load_manifest()
            records.sort(key=lambda record: (record.key, record.seq))
            if any(record.seq < manifest.next_seq for record in records):
                raise CorruptStoreError(
                    "appended record seq must be >= the manifest next_seq"
                )
            for left, right in zip(records, records[1:]):
                if left.key == right.key and left.seq == right.seq:
                    if left != right:
                        raise CorruptStoreError(
                            f"conflicting records for {left.key!r} at seq {left.seq}"
                        )
            max_seq = max(record.seq for record in records)
            ref = self._write_log_segment(records)
            self._publish_segments(
                manifest,
                manifest.segments + (ref,),
                next_seq=max(manifest.next_seq, max_seq + 1),
            )
            return ref

    def _write_log_segment(self, records: list[Record]) -> SegmentRef:
        segment_id = f"log-{uuid.uuid4().hex}"
        relative = f"segments/{segment_id}.jsonl"
        final_path = self.root / relative
        self._write_jsonl_atomic(final_path, records)
        return SegmentRef(
            id=segment_id,
            kind="log",
            files=(relative,),
            record_count=len(records),
            min_seq=min(record.seq for record in records),
            max_seq=max(record.seq for record in records),
            min_key=min(record.key for record in records),
            max_key=max(record.key for record in records),
        )

    def _write_jsonl_atomic(self, path: Path, records: list[Record]) -> None:
        ensure_dir(path.parent)
        fd, temp_name = tempfile.mkstemp(
            prefix=f".{path.name}.", suffix=".tmp", dir=path.parent
        )
        temp_path = Path(temp_name)
        try:
            with os.fdopen(fd, "wb") as handle:
                for record in records:
                    handle.write(record.to_json().encode("utf-8"))
                    handle.write(b"\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(temp_path, path)
            fsync_dir(path.parent)
        except BaseException:
            unlink_quietly(temp_path)
            raise

    def _publish_segments(
        self,
        manifest: Manifest,
        segments: tuple[SegmentRef, ...],
        *,
        next_seq: int,
        commit_id: str | None = None,
        committed_jobs: tuple[str, ...] | None = None,
    ) -> Manifest:
        updated = Manifest(
            format=1,
            generation=manifest.generation + 1,
            next_seq=next_seq,
            segments=segments,
            committed_jobs=(
                manifest.committed_jobs if committed_jobs is None else committed_jobs
            ),
            commit_id=commit_id,
            created_at=utc_now(),
        )
        atomic_write_json(self.manifest_path, updated.to_obj())
        return updated

    def iter_records(
        self, manifest: Manifest | None = None
    ) -> Iterator[tuple[str, Record, int, int]]:
        manifest = self.load_manifest() if manifest is None else manifest
        cursors: list[SourceCursor] = []
        try:
            for segment in manifest.segments:
                for relative in segment.files:
                    cursor = SourceCursor(
                        segment.id,
                        self.resolve(relative),
                        CursorState(segment_id=segment.id, offset=0),
                    )
                    cursors.append(cursor.open())
            for group in iter_key_groups(cursors):
                yield (
                    group.key,
                    group.latest,
                    group.versions,
                    group.duplicates,
                )
        finally:
            for cursor in cursors:
                cursor.close()

    def visible_items(self, manifest: Manifest | None = None) -> dict[str, str]:
        items: dict[str, str] = {}
        for key, latest, _, _ in self.iter_records(manifest):
            if latest.op == "put":
                items[key] = latest.value  # type: ignore[assignment]
            else:
                items.pop(key, None)
        return items

    def validate(self) -> dict[str, int]:
        manifest = self.load_manifest()
        records = 0
        duplicate_keys = 0
        previous_key: str | None = None
        for key, _, versions, duplicates in self.iter_records(manifest):
            records += versions
            duplicate_keys += duplicates
            if previous_key is not None and key < previous_key:
                raise CorruptStoreError("merged records are not sorted")
            previous_key = key
        return {"records": records, "duplicates": duplicate_keys}


class Snapshot:
    """A reader pinned to one manifest generation and its immutable files."""

    def __init__(self, store: Store, manifest: Manifest) -> None:
        self.store = store
        self.manifest = manifest

    @property
    def generation(self) -> int:
        return self.manifest.generation

    def get(self, key: str) -> str | None:
        latest: Record | None = None
        for segment in self.manifest.segments:
            if segment.min_key is not None and key < segment.min_key:
                continue
            if segment.max_key is not None and key > segment.max_key:
                continue
            for relative in segment.files:
                path = self.store.resolve(relative)
                with open(path, "rb") as handle:
                    for line in handle:
                        record = Record.from_obj(json.loads(line))
                        if record.key < key:
                            continue
                        if record.key > key:
                            break
                        if latest is None or record.seq > latest.seq:
                            latest = record
        if latest is None or latest.op == "del":
            return None
        return latest.value

    def items(self, *, include_deleted: bool = False) -> dict[str, str]:
        items: dict[str, str] = {}
        for key, latest, _, _ in self.store.iter_records(self.manifest):
            if latest.op == "put":
                items[key] = latest.value  # type: ignore[assignment]
            elif include_deleted:
                items[key] = "<deleted>"
        return items

    def iter_items(self) -> Iterator[tuple[str, Record]]:
        for key, latest, _, _ in self.store.iter_records(self.manifest):
            yield key, latest
