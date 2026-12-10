"""Integrity verification: zero data diff, zero silent PK overwrite.

Checks run after cutover:
  - full-table compare of source vs target DB (pk, value, revision)
  - full compare of source vs target MQ message streams (msg_id, payload)
  - conflict probes proving conditional writes never silently overwrite:
      * a foreign row planted only on the target must survive backfill
      * a same-revision row must not be replaced by an equal-revision write
"""

from __future__ import annotations

from dataclasses import dataclass, field

from .stores import SimulatedDB, SimulatedMQ


@dataclass
class ConflictProbeResult:
    probes: int = 0
    silent_overwrites: int = 0
    foreign_row_preserved: bool = False
    same_rev_row_preserved: bool = False


@dataclass
class IntegrityReport:
    db_checked: int = 0
    mq_checked: int = 0
    data_diff_count: int = 0
    pk_silent_overwrite_count: int = 0
    conflict_probe: ConflictProbeResult = field(default_factory=ConflictProbeResult)
    outbox_conflicts: int = 0
    preflight_checksum_match: bool = False


def compare_dbs(source: SimulatedDB, target: SimulatedDB) -> tuple[int, int]:
    """Return (rows_checked, diff_count) between source and target."""
    diffs = 0
    checked = 0
    target_rows = {r.pk: r for r in target.scan()}
    for row in source.scan():
        checked += 1
        other = target_rows.get(row.pk)
        if other is None or other.value != row.value or other.revision != row.revision:
            diffs += 1
    return checked, diffs


def compare_mqs(source: SimulatedMQ, target: SimulatedMQ) -> tuple[int, int]:
    """Return (messages_checked, diff_count) between source and target."""
    diffs = 0
    checked = 0
    target_msgs = {m.msg_id: m for m in target.drain()}
    for msg in source.drain():
        checked += 1
        other = target_msgs.get(msg.msg_id)
        if other is None or other.payload != msg.payload:
            diffs += 1
    return checked, diffs


def run_conflict_probes(target: SimulatedDB) -> ConflictProbeResult:
    """Prove conditional writes protect pre-existing target rows."""
    result = ConflictProbeResult()

    target.force_put("probe-foreign", "foreign-value", revision=10**9, origin="foreign")
    applied = target.put("probe-foreign", "stale-dual-write", revision=1)
    row = target.get("probe-foreign")
    result.probes += 1
    result.foreign_row_preserved = (
        not applied and row is not None and row.value == "foreign-value"
    )
    if not result.foreign_row_preserved:
        result.silent_overwrites += 1

    target.force_put("probe-same-rev", "original", revision=7, origin="foreign")
    applied = target.put("probe-same-rev", "intruder", revision=7)
    row = target.get("probe-same-rev")
    result.probes += 1
    result.same_rev_row_preserved = (
        not applied and row is not None and row.value == "original"
    )
    if not result.same_rev_row_preserved:
        result.silent_overwrites += 1

    return result
