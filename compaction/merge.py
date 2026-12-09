from __future__ import annotations

import heapq
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator

from .errors import CorruptStoreError
from .model import CursorState, Record, SegmentRef


@dataclass(slots=True)
class SourceCursor:
    segment_id: str
    path: Path
    state: CursorState
    handle: object | None = None
    current: Record | None = None
    current_offset: int = 0
    eof_offset: int = 0
    _last_key: str | None = None
    _last_seq: int = -1

    def open(self) -> "SourceCursor":
        try:
            self.handle = open(self.path, "rb")
        except OSError as exc:
            raise CorruptStoreError(f"cannot open segment {self.path}: {exc}") from exc
        self._last_key = self.state.last_key
        self._last_seq = self.state.last_seq
        try:
            self.handle.seek(self.state.offset)
        except OSError as exc:
            self.close()
            raise CorruptStoreError(f"cannot seek segment {self.path}: {exc}") from exc
        self._read_next()
        return self

    def close(self) -> None:
        if self.handle is not None:
            self.handle.close()
            self.handle = None

    def _read_next(self) -> None:
        assert self.handle is not None
        self.current_offset = self.handle.tell()
        line = self.handle.readline()
        if not line:
            self.eof_offset = self.handle.tell()
            self.current = None
            return
        try:
            obj = json.loads(line)
            record = Record.from_obj(obj)
        except (json.JSONDecodeError, UnicodeDecodeError, CorruptStoreError) as exc:
            raise CorruptStoreError(
                f"bad record in {self.path} at offset {self.current_offset}: {exc}"
            ) from exc
        if self._last_key is not None and (
            record.key < self._last_key
            or (record.key == self._last_key and record.seq < self._last_seq)
        ):
            raise CorruptStoreError(
                f"segment {self.path} is not sorted at offset {self.current_offset}"
            )
        self._last_key = record.key
        self._last_seq = record.seq
        self.current = record

    def advance(self) -> None:
        self._read_next()

    @property
    def checkpoint_offset(self) -> int:
        return self.current_offset if self.current is not None else self.eof_offset

    def checkpoint(self) -> CursorState:
        return CursorState(
            segment_id=self.segment_id,
            offset=self.checkpoint_offset,
            last_key=self._last_key,
            last_seq=self._last_seq,
        )


def _record_identity(record: Record) -> tuple[str, int, str, str | None]:
    return (record.key, record.seq, record.op, record.value)


@dataclass(slots=True)
class KeyGroup:
    key: str
    latest: Record
    versions: int
    duplicates: int


def iter_key_groups(cursors: list[SourceCursor]) -> Iterator[KeyGroup]:
    """Merge sorted cursors without retaining more than one key group."""
    heap: list[tuple[str, int, int, Record]] = []
    for index, cursor in enumerate(cursors):
        if cursor.current is not None:
            heapq.heappush(
                heap, (cursor.current.key, index, cursor.current.seq, cursor.current)
            )
    while heap:
        key = heap[0][0]
        latest: Record | None = None
        versions = 0
        duplicates = 0
        while heap and heap[0][0] == key:
            _, index, _, record = heapq.heappop(heap)
            cursor = cursors[index]
            versions += 1
            if latest is None or record.seq > latest.seq:
                latest = record
            elif record.seq == latest.seq:
                if _record_identity(record) != _record_identity(latest):
                    raise CorruptStoreError(
                        f"conflicting records for key {key!r} at seq {record.seq}"
                    )
                duplicates += 1
            cursor.advance()
            if cursor.current is not None:
                heapq.heappush(
                    heap,
                    (cursor.current.key, index, cursor.current.seq, cursor.current),
                )
        assert latest is not None
        yield KeyGroup(
            key=key, latest=latest, versions=versions, duplicates=duplicates
        )


def cursor_states_for_refs(
    refs: list[SegmentRef], root: Path
) -> tuple[list[SourceCursor], list[CursorState]]:
    cursors: list[SourceCursor] = []
    states: list[CursorState] = []
    for ref in refs:
        for relative in ref.files:
            state = CursorState(segment_id=ref.id, offset=0)
            cursors.append(SourceCursor(ref.id, root / relative, state))
            states.append(state)
    return cursors, states
