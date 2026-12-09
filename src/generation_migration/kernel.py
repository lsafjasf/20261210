"""In-process reference kernel for transactional KV generation migration.

Generations namespace primary keys as ``<generation>:<raw_id>``. A migration
moves records from an old generation (``g1``) into a new one (``g2``) while
keeping both generations queryable in parallel. The mapper maintains a
bijective old->new mapping; collisions with native target keys are resolved
by allocating fresh keys, never by silently overwriting.
"""

from __future__ import annotations

from dataclasses import dataclass, field


class AmbiguousKeyError(Exception):
    """Raised when a raw id matches multiple generations and none was given."""

    def __init__(self, raw_id: int, candidates: list[str]):
        self.raw_id = raw_id
        self.candidates = sorted(candidates)
        super().__init__(
            f"raw id {raw_id} is ambiguous across generations: {self.candidates}"
        )


@dataclass
class Record:
    key: str
    raw_id: int
    generation: str
    value: bytes
    version: int = 1


def qualify(generation: str, raw_id: int) -> str:
    return f"{generation}:{raw_id}"


@dataclass
class Cluster:
    """Generation-scoped KV store. Writes are conditional: a plain ``put``
    refuses to overwrite an existing key, so collisions surface as events
    instead of silent overwrites."""

    name: str
    records: dict[str, Record] = field(default_factory=dict)
    rejected_overwrites: int = 0

    def put_if_absent(self, record: Record) -> bool:
        if record.key in self.records:
            self.rejected_overwrites += 1
            return False
        self.records[record.key] = record
        return True

    def upsert_same_record(self, record: Record) -> None:
        """Idempotent replay path: only the identical record may be rewritten."""
        existing = self.records.get(record.key)
        if existing is None:
            self.records[record.key] = record
            return
        if existing.value != record.value or existing.version > record.version:
            self.rejected_overwrites += 1
            raise ValueError(f"conflicting write to {record.key}")
        self.records[record.key] = record

    def put_if_newer(self, record: Record) -> None:
        """Source-side mutation: only a strictly newer version may replace."""
        existing = self.records.get(record.key)
        if existing is not None and existing.version >= record.version:
            self.rejected_overwrites += 1
            raise ValueError(f"stale write to {record.key}")
        self.records[record.key] = record

    def apply_migrated(self, record: Record) -> None:
        """Target-side catch-up: accept absent, identical, or strictly newer
        versions. Anything else is a genuine conflict and is refused loudly
        instead of silently overwriting."""
        existing = self.records.get(record.key)
        if existing is None:
            self.records[record.key] = record
            return
        if existing.version < record.version or existing == record:
            self.records[record.key] = record
            return
        self.rejected_overwrites += 1
        raise ValueError(f"conflicting write to {record.key}")

    def get(self, key: str) -> Record | None:
        return self.records.get(key)

    def has(self, key: str) -> bool:
        return key in self.records

    def __len__(self) -> int:
        return len(self.records)


@dataclass
class Mapper:
    """Bijective old-generation -> new-generation key mapping.

    The preferred new key keeps the raw id inside the new generation. If that
    key is already taken (native target record or an earlier allocation), a
    fresh key is allocated from a monotonic counter above the raw id space.
    Every collision is counted and resolved explicitly; nothing is silently
    overwritten. Assignment is idempotent, so replayed batches converge to
    the same mapping.
    """

    new_generation: str
    target: Cluster
    alloc_start: int
    forward: dict[str, str] = field(default_factory=dict)
    reverse: dict[str, str] = field(default_factory=dict)
    collision_events: int = 0
    resolved_collisions: int = 0
    audit_conflicts: int = 0
    _alloc_next: int = 0

    def __post_init__(self) -> None:
        self._alloc_next = self.alloc_start

    def _allocate(self) -> str:
        while True:
            candidate = qualify(self.new_generation, self._alloc_next)
            self._alloc_next += 1
            if not self.target.has(candidate) and candidate not in self.reverse:
                return candidate

    def assign(self, old_key: str, raw_id: int) -> str:
        existing = self.forward.get(old_key)
        if existing is not None:
            return existing
        preferred = qualify(self.new_generation, raw_id)
        if not self.target.has(preferred) and preferred not in self.reverse:
            new_key = preferred
        else:
            self.collision_events += 1
            new_key = self._allocate()
            self.resolved_collisions += 1
        self.forward[old_key] = new_key
        self.reverse[new_key] = old_key
        return new_key

    def audit_replay(self, old_key: str, raw_id: int) -> None:
        """Re-assign during replay; any divergence is an audit conflict."""
        before = self.forward.get(old_key)
        after = self.assign(old_key, raw_id)
        if before is not None and before != after:
            self.audit_conflicts += 1

    def verify_bijective(self) -> list[str]:
        problems: list[str] = []
        for old_key, new_key in self.forward.items():
            if self.reverse.get(new_key) != old_key:
                problems.append(old_key)
        if len(self.forward) != len(self.reverse):
            problems.append("__cardinality__")
        return problems


@dataclass
class Router:
    """Atomic generation router. A single pointer gates cutover; old ids stay
    queryable through the mapping after the pointer flips."""

    clusters: dict[str, Cluster]
    mapper: Mapper
    active_generation: str

    def cutover(self, to_generation: str) -> None:
        if to_generation not in self.clusters:
            raise KeyError(to_generation)
        self.active_generation = to_generation

    def _generations_holding(self, raw_id: int) -> list[str]:
        return [
            qualify(generation, raw_id)
            for generation, cluster in self.clusters.items()
            if cluster.has(qualify(generation, raw_id))
        ]

    def query(self, raw_id: int, generation: str | None = None) -> Record:
        if generation is None:
            candidates = self._generations_holding(raw_id)
            if len(candidates) > 1:
                raise AmbiguousKeyError(raw_id, candidates)
            if not candidates:
                raise KeyError(raw_id)
            generation = candidates[0].split(":", 1)[0]
        key = qualify(generation, raw_id)
        if generation != self.mapper.new_generation:
            mapped = self.mapper.forward.get(key)
            if mapped is not None:
                key = mapped
        record = self._record_for(key)
        if record is None:
            raise KeyError(key)
        return record

    def _record_for(self, key: str) -> Record | None:
        generation = key.split(":", 1)[0]
        cluster = self.clusters.get(generation)
        return cluster.get(key) if cluster else None
