"""Generational file cleanup with explicit ownership handoff and rollback.

The package implements a two-generation ("old" serving, "new" candidate)
cleanup protocol on top of an atomic symlink pointer:

* ``handoff`` stages a complete candidate generation and publishes a manifest
  describing every file in both generations.
* ``cleanup`` removes the retired generation one entry at a time.  Every entry
  is hardlink-backed into a protected rollback tree before its only visible
  name is removed, so the extra-space overhead stays at directory-entry level.
* ``rollback`` restores every deleted entry from the rollback tree and flips
  the serving pointer back to the old generation atomically.
* ``recover`` resumes any interrupted transition after a process restart so
  that both generations always have a documented owner.
"""

from .manager import (
    CleanupBudget,
    CleanupManager,
    HandoffError,
    RollbackError,
    StateError,
)
from .manifest import HandoffManifest, ManifestEntry, FileMeta

__all__ = [
    "CleanupBudget",
    "CleanupManager",
    "HandoffError",
    "HandoffManifest",
    "ManifestEntry",
    "FileMeta",
    "RollbackError",
    "StateError",
]
