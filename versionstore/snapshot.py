"""Read views over the multi-layer store.

A :class:`Snapshot` pins a sequence number and the exact set of layers that
were committed when it was created, which gives 100% stable reads even while
background compaction replaces layers underneath. A :class:`GlobalView` is the
cross-layer convenience view that always resolves to the newest committed
state and collapses every layer's versions into one result per key.
"""

from __future__ import annotations

from collections.abc import Iterator

from .memtable import Memtable
from .run import Run


class Snapshot:
    def __init__(self, store, seqno: int, layers: list[Memtable | Run]):
        self._store = store
        self.seqno = seqno
        self._layers = layers
        self.closed = False

    def get(self, key: bytes) -> bytes | None:
        """Return the newest visible value, or ``None`` for missing/deleted."""
        for layer in self._layers:
            hit = layer.get(key, self.seqno)
            if hit is not None:
                return hit[1]
        return None

    def scan(self, start: bytes | None = None, end: bytes | None = None
             ) -> Iterator[tuple[bytes, bytes]]:
        for key, _seqno, value in self._store.merge_scan(self._layers, start, end, self.seqno):
            if value is not None:
                yield key, value

    def get_many(self, keys) -> dict[bytes, bytes]:
        return {key: value for key in keys if (value := self.get(key)) is not None}

    def close(self) -> None:
        if not self.closed:
            self.closed = True
            self._store._release_snapshot(self)

    def __enter__(self) -> "Snapshot":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()


class GlobalView:
    """Cross-layer globally visible view over a live store."""

    def __init__(self, store):
        self._store = store

    def snapshot(self) -> Snapshot:
        return self._store.snapshot()

    def get(self, key: bytes) -> bytes | None:
        with self._store.snapshot() as snap:
            return snap.get(key)

    def get_many(self, keys) -> dict[bytes, bytes]:
        with self._store.snapshot() as snap:
            return snap.get_many(keys)

    def scan(self, start: bytes | None = None, end: bytes | None = None
             ) -> list[tuple[bytes, bytes]]:
        with self._store.snapshot() as snap:
            return list(snap.scan(start, end))

    def multi_get(self, keys) -> Iterator[bytes | None]:
        with self._store.snapshot() as snap:
            for key in keys:
                yield snap.get(key)
