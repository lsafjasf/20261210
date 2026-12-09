"""Acceptance scenario: build clusters, run the migration, verify the gates."""

from __future__ import annotations

import hashlib
import random
import time
from dataclasses import dataclass, field

from .kernel import AmbiguousKeyError, Cluster, Mapper, Record, Router, qualify

OLD_GENERATION = "g1"
NEW_GENERATION = "g2"


@dataclass(frozen=True)
class Sla:
    migration_limit_s: int = 1800
    extension_budget_s: int = 600
    mapping_convergence_limit_s: float = 5.0
    max_storage_ratio: float = 0.2
    extension_allowed: bool = True


@dataclass(frozen=True)
class Config:
    entities: int = 100_000
    value_bytes: int = 512
    overlap_ratio: float = 0.3
    delta_count: int = 2_000
    new_source_keys: int = 500
    batch_size: int = 1_000
    replay_batches: int = 1
    seed: int = 20261210
    production_entities: int = 10_000_000
    effective_rate_per_s: float = 10_000.0
    delta_ratio: float = 0.02
    arbitration_rate_per_s: float = 20_000.0
    extension_allowed: bool = True
    sla: Sla = field(default_factory=Sla)


def _value(seed: int, raw_id: int, version: int, value_bytes: int) -> bytes:
    digest = hashlib.sha256(f"{seed}:{raw_id}:{version}".encode()).digest()
    return (digest * (value_bytes // len(digest) + 1))[:value_bytes]


def build_clusters(config: Config) -> tuple[Cluster, Cluster]:
    """Source holds ``entities`` g1 records; target holds native g2 records
    whose raw ids overlap the first ``overlap_ratio`` of the source space."""
    source = Cluster(OLD_GENERATION)
    target = Cluster(NEW_GENERATION)
    for raw_id in range(1, config.entities + 1):
        source.put_if_absent(
            Record(
                qualify(OLD_GENERATION, raw_id),
                raw_id,
                OLD_GENERATION,
                _value(config.seed, raw_id, 1, config.value_bytes),
            )
        )
    overlap = int(config.entities * config.overlap_ratio)
    for raw_id in range(1, overlap + 1):
        target.put_if_absent(
            Record(
                qualify(NEW_GENERATION, raw_id),
                raw_id,
                NEW_GENERATION,
                _value(config.seed, raw_id, 0, config.value_bytes),
            )
        )
    return source, target


def apply_delta(config: Config, source: Cluster) -> dict[str, int]:
    """Mutate the source after backfill starts: version bumps on existing
    keys plus brand-new keys, to be caught by the catch-up replay."""
    rng = random.Random(config.seed + 1)
    updated = rng.sample(range(1, config.entities + 1), config.delta_count)
    for raw_id in updated:
        key = qualify(OLD_GENERATION, raw_id)
        record = source.get(key)
        source.put_if_newer(
            Record(
                key,
                raw_id,
                OLD_GENERATION,
                _value(config.seed, raw_id, record.version + 1, config.value_bytes),
                record.version + 1,
            )
        )
    new_ids = range(config.entities + 1, config.entities + config.new_source_keys + 1)
    for raw_id in new_ids:
        source.put_if_absent(
            Record(
                qualify(OLD_GENERATION, raw_id),
                raw_id,
                OLD_GENERATION,
                _value(config.seed, raw_id, 1, config.value_bytes),
            )
        )
    return {"delta_updates": config.delta_count, "delta_new_source_keys": config.new_source_keys}


@dataclass
class MigrationResult:
    source: Cluster
    target: Cluster
    mapper: Mapper
    router: Router
    backfill_seconds: float
    mapping_convergence_seconds: float
    cutover_seconds: float
    end_to_end_seconds: float
    old_query_hits: int
    new_query_hits: int
    ambiguity: dict
    delta_counts: dict


def _migrate_batch(mapper: Mapper, target: Cluster, records: list[Record]) -> None:
    for record in records:
        new_key = mapper.assign(record.key, record.raw_id)
        target.apply_migrated(
            Record(new_key, record.raw_id, NEW_GENERATION, record.value, record.version)
        )


def run_migration(config: Config) -> MigrationResult:
    started = time.perf_counter()
    source, target = build_clusters(config)
    mapper = Mapper(
        NEW_GENERATION,
        target,
        alloc_start=config.entities + config.new_source_keys + 1,
    )
    router = Router(
        {OLD_GENERATION: source, NEW_GENERATION: target},
        mapper,
        active_generation=OLD_GENERATION,
    )

    backfill_started = time.perf_counter()
    keys = sorted(source.records, key=lambda key: source.records[key].raw_id)
    for offset in range(0, len(keys), config.batch_size):
        batch = [source.records[key] for key in keys[offset : offset + config.batch_size]]
        _migrate_batch(mapper, target, batch)
    backfill_seconds = time.perf_counter() - backfill_started

    delta_counts = apply_delta(config, source)

    mapping_started = time.perf_counter()
    for _ in range(config.replay_batches + 1):
        keys = sorted(source.records, key=lambda key: source.records[key].raw_id)
        for offset in range(0, len(keys), config.batch_size):
            batch = [source.records[key] for key in keys[offset : offset + config.batch_size]]
            for record in batch:
                mapper.audit_replay(record.key, record.raw_id)
            _migrate_batch(mapper, target, batch)
    mapping_convergence_seconds = time.perf_counter() - mapping_started

    cutover_started = time.perf_counter()
    router.cutover(NEW_GENERATION)
    cutover_seconds = time.perf_counter() - cutover_started

    old_query_hits = 0
    new_query_hits = 0
    for record in source.records.values():
        if router.query(record.raw_id, generation=OLD_GENERATION).value == record.value:
            old_query_hits += 1
        new_key = mapper.forward[record.key]
        if router.query(int(new_key.split(":", 1)[1]), generation=NEW_GENERATION).value == record.value:
            new_query_hits += 1

    try:
        router.query(1)
        ambiguity = {"checked": True, "ambiguous": False, "candidates": [], "behavior": "unexpected"}
    except AmbiguousKeyError as error:
        ambiguity = {
            "checked": True,
            "ambiguous": True,
            "candidates": error.candidates,
            "behavior": "fail closed; callers must supply generation or qualified name",
        }

    return MigrationResult(
        source=source,
        target=target,
        mapper=mapper,
        router=router,
        backfill_seconds=backfill_seconds,
        mapping_convergence_seconds=mapping_convergence_seconds,
        cutover_seconds=cutover_seconds,
        end_to_end_seconds=time.perf_counter() - started,
        old_query_hits=old_query_hits,
        new_query_hits=new_query_hits,
        ambiguity=ambiguity,
        delta_counts=delta_counts,
    )


def verify(result: MigrationResult) -> dict:
    """Check the hard gates: total mapping coverage, bijectivity, and
    content/version fidelity between source and migrated target records."""
    mapper = result.mapper
    target = result.target
    missing_mapping: list[str] = []
    missing_target: list[str] = []
    version_mismatch: list[str] = []
    content_mismatch: list[str] = []
    seen_new: dict[str, str] = {}
    duplicate_old: list[str] = []
    duplicate_new: list[str] = []

    for old_key, record in result.source.records.items():
        new_key = mapper.forward.get(old_key)
        if new_key is None:
            missing_mapping.append(old_key)
            continue
        if new_key in seen_new:
            duplicate_new.append(new_key)
        seen_new[new_key] = old_key
        migrated = target.get(new_key)
        if migrated is None:
            missing_target.append(new_key)
            continue
        if migrated.version != record.version:
            version_mismatch.append(old_key)
        if migrated.value != record.value:
            content_mismatch.append(old_key)

    for old_key in mapper.forward:
        if old_key not in result.source.records:
            duplicate_old.append(old_key)

    reverse_broken = mapper.verify_bijective()
    omitted = result.old_query_hits + result.new_query_hits
    expected = 2 * len(result.source.records)

    verification = {
        "source_records": len(result.source.records),
        "mapped_old": len(mapper.forward),
        "mapped_new": len(mapper.reverse),
        "target_records_for_mappings": len(result.source) - len(missing_target),
        "omission_count": expected - omitted,
        "duplicate_count": len(duplicate_old) + len(duplicate_new),
        "mismatch_count": len(version_mismatch) + len(content_mismatch),
        "conflict_count": mapper.audit_conflicts + target.rejected_overwrites,
        "collision_events": mapper.collision_events,
        "resolved_collisions": mapper.resolved_collisions,
        "missing_mapping_samples": missing_mapping[:5],
        "missing_target_samples": missing_target[:5],
        "reverse_broken_samples": reverse_broken[:5],
        "duplicate_old_samples": duplicate_old[:5],
        "duplicate_new_samples": duplicate_new[:5],
        "version_mismatch_samples": version_mismatch[:5],
        "content_mismatch_samples": content_mismatch[:5],
        "conflict_samples": [],
    }
    verification["valid"] = (
        verification["omission_count"] == 0
        and verification["duplicate_count"] == 0
        and verification["mismatch_count"] == 0
        and verification["conflict_count"] == 0
        and not reverse_broken
        and not missing_mapping
        and not missing_target
        and mapper.collision_events == mapper.resolved_collisions
    )
    return verification


RECORD_OVERHEAD_BYTES = 16
FORWARD_ENTRY_BYTES = 24
REVERSE_ENTRY_BYTES = 24
CANONICAL_ROW_BYTES = 18


def storage_report(config: Config, result: MigrationResult) -> dict:
    """Extra storage = bidirectional mapping index + canonical row metadata,
    charged against the live target keyspace. Must stay under the SLA cap."""
    target_keyspace_bytes = sum(
        len(record.key.encode()) + len(record.value) + RECORD_OVERHEAD_BYTES
        for record in result.target.records.values()
    )
    entries = len(result.mapper.forward)
    forward_bytes = entries * FORWARD_ENTRY_BYTES
    reverse_bytes = entries * REVERSE_ENTRY_BYTES
    canonical_bytes = entries * CANONICAL_ROW_BYTES
    extra = forward_bytes + reverse_bytes + canonical_bytes
    allowed = int(target_keyspace_bytes * config.sla.max_storage_ratio)
    return {
        "target_keyspace_bytes": target_keyspace_bytes,
        "mapping_extra_bytes": extra,
        "ratio": round(extra / target_keyspace_bytes, 5),
        "max_ratio": config.sla.max_storage_ratio,
        "allowed_mapping_bytes": allowed,
        "headroom_bytes": allowed - extra,
        "ok": extra <= allowed,
        "forward_index_bytes": forward_bytes,
        "reverse_index_bytes": reverse_bytes,
        "canonical_rows_bytes": canonical_bytes,
    }


def capacity_plan(
    config: Config,
    mapping_measured_seconds: float,
    storage_ratio: float,
    worst_case_arbitration: bool = False,
    extension_allowed: bool = True,
) -> dict:
    """Scale the measured run to production volume and check the schedule.

    Base plan: bulk copy + delta catch-up + mapping reserve + atomic cutover
    + arbitration of the overlapped (colliding) range. The worst-case drill
    adds a full two-pass bidirectional re-arbitration of both keyspaces,
    which only fits by spending part of the 10-minute extension budget.
    """
    entities = config.production_entities
    rate = config.effective_rate_per_s
    copy_seconds = entities / rate
    catchup_seconds = entities * config.delta_ratio / rate
    cutover_reserve_seconds = 0.2
    overlapped = entities * config.overlap_ratio
    if worst_case_arbitration:
        arbitration_seconds = (
            2 * (entities + overlapped + entities * config.delta_ratio)
            / config.arbitration_rate_per_s
        )
    else:
        arbitration_seconds = overlapped / config.arbitration_rate_per_s
    required = (
        copy_seconds
        + catchup_seconds
        + mapping_measured_seconds
        + cutover_reserve_seconds
        + arbitration_seconds
    )
    base_limit = config.sla.migration_limit_s
    extension_required = max(0.0, required - base_limit)
    extension_used = 0.0
    reasons: list[str] = []
    if extension_required > 0:
        if not extension_allowed:
            reasons.append(
                "extension is required for zero-duplicate arbitration but is disabled"
            )
        elif extension_required > config.sla.extension_budget_s:
            reasons.append("extension exceeds the 10-minute budget")
        else:
            extension_used = extension_required
    extended_deadline = base_limit + (
        config.sla.extension_budget_s if extension_used else 0.0
    )
    mapping_ok = mapping_measured_seconds <= config.sla.mapping_convergence_limit_s
    storage_ok = storage_ratio <= config.sla.max_storage_ratio
    if not mapping_ok:
        reasons.append("mapping convergence exceeds 5 seconds")
    if not storage_ok:
        reasons.append("extra storage exceeds 20 percent of target keyspace")
    return {
        "entities": entities,
        "effective_rate_per_s": rate,
        "copy_seconds": copy_seconds,
        "delta_ratio": config.delta_ratio,
        "catchup_seconds": catchup_seconds,
        "mapping_reserve_seconds": mapping_measured_seconds,
        "cutover_reserve_seconds": cutover_reserve_seconds,
        "arbitration_seconds": arbitration_seconds,
        "base_required_seconds": round(required, 6),
        "base_slack_seconds": round(max(0.0, base_limit - required), 6),
        "extension_required_seconds": round(extension_required, 6),
        "extension_used_seconds": round(extension_used, 6),
        "total_deadline_seconds": extended_deadline,
        "within_base_limit": required <= base_limit,
        "within_extended_limit": required <= extended_deadline,
        "mapping_slo_measured_seconds": round(mapping_measured_seconds, 6),
        "mapping_slo_ok": mapping_ok,
        "storage_ratio": storage_ratio,
        "storage_ok": storage_ok,
        "ok": not reasons,
        "reasons": reasons,
    }
