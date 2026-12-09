"""Versioned generation store with pinned snapshot roaming.

A store exposes exactly one current generation at any time. Readers pin a
generation by opening a Snapshot; every read through that handle is served
from the same immutable version view, even while a background migration
replaces the current generation. Cutover is an atomic pointer swap, so
readers never observe a partially migrated tree.
"""
from __future__ import annotations

import shutil
import threading
from pathlib import Path


class GenerationView:
    """Immutable view of one generation. Reads are lock-free."""

    kind = "base"

    def __init__(self, gen_id: str, seq: int):
        self.gen_id = gen_id
        self.seq = seq

    def read(self, path: str) -> bytes:
        raise NotImplementedError

    def paths(self) -> list[str]:
        raise NotImplementedError

    def size_of(self, path: str) -> int:
        raise NotImplementedError

    def destroy(self) -> None:
        """Release underlying storage once no snapshot pins this view."""


class MemoryGeneration(GenerationView):
    kind = "memory"

    def __init__(self, gen_id: str, seq: int, data: dict[str, bytes]):
        super().__init__(gen_id, seq)
        self._data = dict(data)

    def read(self, path: str) -> bytes:
        try:
            return self._data[path]
        except KeyError:
            raise FileNotFoundError(path) from None

    def paths(self) -> list[str]:
        return sorted(self._data)

    def size_of(self, path: str) -> int:
        return len(self.read(path))

    def bytes_of(self, path: str) -> bytes:
        return self.read(path)

    def destroy(self) -> None:
        self._data.clear()


class FsGeneration(GenerationView):
    kind = "fs"

    def __init__(self, gen_id: str, seq: int, root: Path):
        super().__init__(gen_id, seq)
        self.root = Path(root)

    def _full(self, path: str) -> Path:
        base = self.root.resolve()
        full = (base / path).resolve()
        if full != base and base not in full.parents:
            raise ValueError(f"path escapes generation root: {path!r}")
        return full

    def read(self, path: str) -> bytes:
        return self._full(path).read_bytes()

    def paths(self) -> list[str]:
        return sorted(
            str(p.relative_to(self.root))
            for p in self.root.rglob("*")
            if p.is_file()
        )

    def size_of(self, path: str) -> int:
        return self._full(path).stat().st_size

    def destroy(self) -> None:
        shutil.rmtree(self.root, ignore_errors=True)


class Snapshot:
    """Pinned read handle. Every read sticks to one generation view."""

    def __init__(self, store: "VersionedStore", generation: GenerationView):
        self._store = store
        self._generation = generation
        self._closed = False

    @property
    def gen_id(self) -> str:
        return self._generation.gen_id

    @property
    def generation(self) -> GenerationView:
        return self._generation

    def read(self, path: str) -> bytes:
        if self._closed:
            raise RuntimeError("snapshot is closed")
        return self._generation.read(path)

    def paths(self) -> list[str]:
        return self._generation.paths()

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self._store._release(self._generation)

    def __enter__(self) -> "Snapshot":
        return self

    def __exit__(self, *exc) -> None:
        self.close()


class VersionedStore:
    """Holds generations and the atomic current-generation pointer."""

    def __init__(self, kind: str = "memory", root: str | Path | None = None,
                 initial: dict[str, bytes] | None = None):
        if kind not in ("memory", "fs"):
            raise ValueError(f"unknown store kind: {kind!r}")
        if kind == "fs" and root is None:
            raise ValueError("fs store requires a root directory")
        self.kind = kind
        self.root = Path(root) if root is not None else None
        if self.root is not None:
            (self.root / "gens").mkdir(parents=True, exist_ok=True)
            (self.root / "meta").mkdir(parents=True, exist_ok=True)
            (self.root / "staging").mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()  # guards pins/liveness only, never reads
        self._pins: dict[str, int] = {}
        self._live: dict[str, GenerationView] = {}
        self._current = self._bootstrap(initial or {})
        self._live[self._current.gen_id] = self._current

    def _bootstrap(self, initial: dict[str, bytes]) -> GenerationView:
        if self.kind == "memory":
            return MemoryGeneration("gen-0000", 0, initial)
        gen_dir = self.root / "gens" / "gen-0000"
        gen_dir.mkdir(parents=True, exist_ok=True)
        for rel, blob in initial.items():
            target = gen_dir / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(blob)
        return FsGeneration("gen-0000", 0, gen_dir)

    @property
    def current(self) -> GenerationView:
        return self._current

    def snapshot(self) -> Snapshot:
        """Pin the current generation. O(1); never blocked by migration."""
        generation = self._current
        with self._lock:
            self._pins[generation.gen_id] = self._pins.get(generation.gen_id, 0) + 1
        return Snapshot(self, generation)

    def read(self, path: str) -> bytes:
        """Read from the latest generation view."""
        return self._current.read(path)

    def _release(self, generation: GenerationView) -> None:
        with self._lock:
            remaining = self._pins.get(generation.gen_id, 0) - 1
            if remaining <= 0:
                self._pins.pop(generation.gen_id, None)
            else:
                self._pins[generation.gen_id] = remaining
            self._gc_locked()

    def _commit(self, generation: GenerationView) -> None:
        """Atomic cutover: swap the current pointer, then GC unpinned views."""
        with self._lock:
            self._live[generation.gen_id] = generation
            self._current = generation
            self._gc_locked()

    def _gc_locked(self) -> None:
        current_id = self._current.gen_id
        for gen_id, generation in list(self._live.items()):
            if gen_id != current_id and self._pins.get(gen_id, 0) <= 0:
                del self._live[gen_id]
                generation.destroy()
