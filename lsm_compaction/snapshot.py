"""Immutable read snapshots used to serve foreground queries lock-free.

The manifest swaps in a new :class:`ReadSnapshot` on every publish/retire/delete
transition. Readers grab a single reference and traverse it without holding any
write lock, so compaction metadata changes can never stall a point lookup.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .manifest import SSTable


@dataclass(frozen=True)
class ReadSnapshot:
    active_by_shard: tuple[tuple[SSTable, ...], ...]
    temp_bytes: int
    active_bytes: int
    state_counts: dict[str, int]
