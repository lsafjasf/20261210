"""File lifecycle states and the legal transitions between them.

Every SST file participates in compaction through an explicit state machine so
that the file's lifetime is always unambiguous, even when several compaction
groups are running concurrently:

    TEMP -> ACTIVE -> RETIRED -> DELETED

* TEMP    : a compaction job is currently writing the file; queries must skip it.
* ACTIVE  : published into a level and visible to queries.
* RETIRED : superseded by a newer file but retained for the grace window.
* DELETED : physically removed once the retention window has elapsed.
"""

from __future__ import annotations

import enum


class FileState(str, enum.Enum):
    TEMP = "temp"
    ACTIVE = "active"
    RETIRED = "retired"
    DELETED = "deleted"


_TRANSITIONS = {
    FileState.TEMP: frozenset({FileState.ACTIVE, FileState.DELETED}),
    FileState.ACTIVE: frozenset({FileState.RETIRED, FileState.DELETED}),
    FileState.RETIRED: frozenset({FileState.DELETED}),
    FileState.DELETED: frozenset(),
}


def can_transition(src: FileState, dst: FileState) -> bool:
    return dst in _TRANSITIONS[src]


def require_transition(src: FileState, dst: FileState) -> None:
    if not can_transition(src, dst):
        raise IllegalStateTransition(f"illegal file transition {src.value} -> {dst.value}")


class IllegalStateTransition(RuntimeError):
    """Raised when a file is moved through an unsupported lifecycle edge."""
