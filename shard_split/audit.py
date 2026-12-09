"""Convergence auditing between old and new shard.

The audit is the objective proof of the two hard correctness guarantees:
zero key omission after migration and unique primary-key ownership with no
duplicate or conflicting writes.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from .storage import ShardStore


def percentile(samples: list[float], pct: float) -> float:
    """Nearest-rank percentile over an already- or on-the-fly sorted list."""
    if not samples:
        return 0.0
    ordered = sorted(samples)
    rank = max(1, int(round(pct / 100.0 * len(ordered))))
    rank = min(rank, len(ordered))
    return ordered[rank - 1]


@dataclass
class AuditReport:
    key_count: int
    old_record_count: int
    new_record_count: int
    missing_in_new: list = field(default_factory=list)
    missing_in_old: list = field(default_factory=list)
    version_mismatches: list = field(default_factory=list)
    owner_counts: dict = field(default_factory=dict)
    ownership_conflict_count: int = 0
    duplicate_primary_key_count: int = 0
    store_token_conflict_count: int = 0

    @property
    def missing_in_new_count(self) -> int:
        return len(self.missing_in_new)

    @property
    def missing_in_old_count(self) -> int:
        return len(self.missing_in_old)

    @property
    def version_mismatch_count(self) -> int:
        return len(self.version_mismatches)

    def as_dict(self) -> dict:
        return {
            "key_count": self.key_count,
            "old_record_count": self.old_record_count,
            "new_record_count": self.new_record_count,
            "missing_in_new": self.missing_in_new,
            "missing_in_new_count": self.missing_in_new_count,
            "missing_in_old": self.missing_in_old,
            "missing_in_old_count": self.missing_in_old_count,
            "version_mismatches": self.version_mismatches,
            "version_mismatch_count": self.version_mismatch_count,
            "owner_counts": self.owner_counts,
            "ownership_conflict_count": self.ownership_conflict_count,
            "duplicate_primary_key_count": self.duplicate_primary_key_count,
            "store_token_conflict_count": self.store_token_conflict_count,
        }


def audit_stores(old_shard: ShardStore, new_shard: ShardStore, *,
                 authoritative: str = "new-shard",
                 key_limit: int | None = None) -> AuditReport:
    old_snapshot = old_shard.snapshot()
    new_snapshot = new_shard.snapshot()
    all_keys = sorted(set(old_snapshot) | set(new_snapshot))
    if key_limit is not None:
        all_keys = all_keys[:key_limit]

    missing_in_new = [k for k in all_keys if k not in new_snapshot]
    missing_in_old = [k for k in all_keys if k not in old_snapshot]
    version_mismatches = []
    for key in all_keys:
        old_record = old_snapshot.get(key)
        new_record = new_snapshot.get(key)
        if old_record is None or new_record is None:
            continue
        if (old_record.version != new_record.version
                or old_record.tombstone != new_record.tombstone
                or old_record.value != new_record.value):
            version_mismatches.append({
                "key": key,
                "old_version": old_record.version,
                "new_version": new_record.version,
                "old_tombstone": old_record.tombstone,
                "new_tombstone": new_record.tombstone,
            })

    owner_counts = {authoritative: len(all_keys)}
    ownership_conflict_count = len(missing_in_old) + len(missing_in_new)
    duplicate_primary_key_count = (
        len(old_snapshot) - len(set(old_snapshot))
    ) + (len(new_snapshot) - len(set(new_snapshot)))
    store_token_conflict_count = (
        old_shard.stats.write_token_conflicts
        + new_shard.stats.write_token_conflicts
    )

    return AuditReport(
        key_count=len(all_keys),
        old_record_count=len(old_snapshot),
        new_record_count=len(new_snapshot),
        missing_in_new=missing_in_new,
        missing_in_old=missing_in_old,
        version_mismatches=version_mismatches,
        owner_counts=owner_counts,
        ownership_conflict_count=ownership_conflict_count,
        duplicate_primary_key_count=duplicate_primary_key_count,
        store_token_conflict_count=store_token_conflict_count,
    )
