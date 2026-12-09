"""On-disk layout helpers and the reader-facing query interface.

Layout rooted at a managed directory ``root``::

    root/
      current -> generations/<active_id>   (atomic symlink pointer)
      generations/<id>/...                 (immutable generation trees)
      state/state.json                     (state machine + ownership)
      state/cleanup.lock                   (inter-process lock)
      state/runs/<run_id>/handoff.json     (manifest contract)
      state/runs/<run_id>/events.jsonl     (audit log)
      state/runs/<run_id>/rollback-tree/   (hardlink backup of deleted files)

Readers only ever resolve through ``current`` so they observe one complete
generation atomically: the symlink switch is a single ``rename(2)``.
"""

from __future__ import annotations

import os

from .manifest import safe_relative_path, validate_generation_id

CURRENT_LINK = "current"
GENERATIONS_DIR = "generations"
STATE_DIR = "state"


class Layout:
    """Path resolution for a managed root."""

    def __init__(self, root: str) -> None:
        self.root = os.path.abspath(root)
        self.current_link = os.path.join(self.root, CURRENT_LINK)
        self.generations_dir = os.path.join(self.root, GENERATIONS_DIR)
        self.state_dir = os.path.join(self.root, STATE_DIR)

    def generation_root(self, generation_id: str) -> str:
        validate_generation_id(generation_id)
        return os.path.join(self.generations_dir, generation_id)

    def run_root(self, run_id: str) -> str:
        safe_run = validate_generation_id(run_id)
        return os.path.join(self.state_dir, "runs", safe_run)

    def manifest_path(self, run_id: str) -> str:
        return os.path.join(self.run_root(run_id), "handoff.json")

    def events_path(self, run_id: str) -> str:
        return os.path.join(self.run_root(run_id), "events.jsonl")

    def rollback_root(self, run_id: str) -> str:
        return os.path.join(self.run_root(run_id), "rollback-tree")

    def active_generation_id(self) -> str | None:
        """Return the generation id published by ``current`` (if any)."""

        if not os.path.islink(self.current_link):
            if os.path.exists(self.current_link):
                raise NotADirectoryError(
                    f"{self.current_link!r} must be a symlink"
                )
            return None
        target = os.readlink(self.current_link)
        if os.path.isabs(target):
            return os.path.basename(target.rstrip("/"))
        return os.path.basename(target.rstrip("/"))

    def publish_pointer(self, generation_id: str) -> None:
        """Atomically point ``current`` at ``generations/<generation_id>``.

        A temporary symlink is created beside the real pointer and renamed
        over it, so concurrent readers never see a missing or partial link.
        """

        validate_generation_id(generation_id)
        target = f"{GENERATIONS_DIR}/{generation_id}"
        if not os.path.isdir(os.path.join(self.root, target)):
            raise FileNotFoundError(
                f"generation {generation_id!r} is not fully published"
            )
        tmp_link = os.path.join(
            self.root, f".current.tmp.{os.getpid()}.{os.path.basename(target)}"
        )
        if os.path.lexists(tmp_link):
            os.unlink(tmp_link)
        os.symlink(target, tmp_link)
        os.replace(tmp_link, self.current_link)
        self._fsync_dir(self.root)

    @staticmethod
    def _fsync_dir(path: str) -> None:
        fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def resolve(self, relative_path: str) -> str:
        """Resolve a relative path against the active generation only."""

        relative = safe_relative_path(relative_path)
        active = self.active_generation_id()
        if active is None:
            raise FileNotFoundError("no active generation is published")
        return os.path.join(self.generation_root(active), relative)

    def query(self, relative_path: str) -> bytes:
        """Read file content through the ``current`` pointer.

        Raises ``FileNotFoundError`` when no active generation or the file
        exists; callers never receive content from a half-published tree.
        """

        with open(self.resolve(relative_path), "rb") as handle:
            return handle.read()

    def walk_generation(self, generation_id: str) -> list[str]:
        """Return sorted relative file paths of one generation tree."""

        root = self.generation_root(generation_id)
        if not os.path.isdir(root):
            return []
        results: list[str] = []
        for current_dir, dirnames, filenames in os.walk(root):
            dirnames.sort()
            for name in sorted(filenames):
                absolute = os.path.join(current_dir, name)
                relative = os.path.relpath(absolute, root).replace(os.sep, "/")
                results.append(safe_relative_path(relative))
        return results
