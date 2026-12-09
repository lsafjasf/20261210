from __future__ import annotations

from typing import Any

from .migration import MigrationCoordinator
from .models import LIMIT_ROLLBACK_READ_S


def verify_replicated_state(
    coordinator: MigrationCoordinator,
    initial_ids: list[str],
    duplicate_ids: list[str],
    key_reuse_ids: list[str],
    probe_id: str,
) -> dict[str, Any]:
    source = coordinator.source
    target = coordinator.target

    missing: list[str] = []
    generation_mismatches: list[str] = []
    heartbeat_mismatch_count = 0

    for session_id in initial_ids:
        source_record = source.read(session_id) if source.has(session_id) else None
        target_record = target.read(session_id) if target.has(session_id) else None
        if source_record is None or target_record is None:
            missing.append(session_id)
            continue
        if source_record.generation != target_record.generation:
            generation_mismatches.append(session_id)
        if source_record.heartbeat_count != target_record.heartbeat_count:
            heartbeat_mismatch_count += 1

    duplicate_unique = sorted(set(duplicate_ids))
    key_unique = sorted(set(key_reuse_ids))

    duplicate_login_groups: dict[str, list[str]] = {}
    request_to_sessions: dict[str, set[str]] = {}
    for session_id in duplicate_unique:
        record = target.read(session_id)
        if record.request_id:
            request_to_sessions.setdefault(record.request_id, set()).add(session_id)
    for request_id, sessions in request_to_sessions.items():
        if len(sessions) > 1:
            duplicate_login_groups[request_id] = sorted(sessions)

    probe_source = source.read(probe_id) if source.has(probe_id) else None
    probe_target = target.read(probe_id) if target.has(probe_id) else None
    probe_read_on_source = probe_source is not None
    probe_generation_preserved = (
        probe_source is not None
        and probe_target is not None
        and probe_source.generation == probe_target.generation == 1
    )
    probe_heartbeat_replicated = (
        probe_source is not None
        and probe_target is not None
        and probe_source.heartbeat_count == probe_target.heartbeat_count == 1
    )
    post_cutover_update_replicated = (
        coordinator.fingerprints_match()
        and probe_heartbeat_replicated
    )

    return {
        "initial_sessions": len(initial_ids),
        "missing_session_ids": missing,
        "missing_count": len(missing),
        "generation_mismatch_ids": generation_mismatches,
        "generation_mismatch_count": len(generation_mismatches),
        "heartbeat_mismatch_count": heartbeat_mismatch_count,
        "duplicate_login_groups": duplicate_login_groups,
        "same_request_session_ids": duplicate_unique,
        "key_reuse_session_ids": key_unique,
        "post_cutover": {
            "probe_read_on_source": probe_read_on_source,
            "probe_generation_preserved": probe_generation_preserved,
            "probe_heartbeat_replicated": probe_heartbeat_replicated,
            "post_cutover_update_replicated": post_cutover_update_replicated,
            "source_target_fingerprint_match_after_rollback": False,
        },
    }


def rollback_and_verify(
    coordinator: MigrationCoordinator,
    probe_id: str,
    metrics: Any | None = None,
) -> dict[str, Any]:
    rollback = coordinator.rollback(probe_id)
    if metrics is not None:
        metrics.latency("rollback_read").record_seconds(rollback["read_delay_s"])
    rollback["checks"]["rollback_read_new_session_within_5s"] = (
        rollback["read_delay_s"] <= LIMIT_ROLLBACK_READ_S
    )
    return rollback


def build_case_checks(case: dict[str, Any]) -> dict[str, bool]:
    migration = case["migration"]
    workload = case["workload"]
    verification = case["verification"]
    rollback = case.get("rollback") or {}
    post = verification["post_cutover"]

    checks = {
        "migration_completed": migration.get("error") is None
        and migration.get("phase") == "active_target",
        "switch_within_10s": bool(migration["checks"]["switch_within_10s"]),
        "cutover_within_10s": bool(migration["checks"]["cutover_within_10s"]),
        "state_checksum_matches": bool(migration["checksum_match"]),
        "zero_session_loss": verification["missing_count"] == 0,
        "identity_generation_preserved": verification["generation_mismatch_count"] == 0,
        "all_heartbeats_applied": verification["heartbeat_mismatch_count"] == 0,
        "zero_workload_errors": not workload["heartbeat_errors"]
        and not workload["thread_errors"],
        "duplicate_request_single_session": workload["duplicate_request_unique_sessions"] == 1,
        "same_login_key_reuses_session": workload["key_reuse_unique_sessions"] == 1,
        "zero_active_duplicate_login_slots": not verification["duplicate_login_groups"],
        "memory_accounting_within_128mb": migration["memory"]["peak_charged_bytes"]
        <= migration["memory"]["limit_bytes"],
        "retention_delay_30m": bool(migration["checks"]["retention_delay_30m"]),
        "rollback_read_new_session_within_5s": bool(
            rollback.get("checks", {}).get("rollback_read_new_session_within_5s", False)
        ),
        "rollback_completed": bool(rollback.get("checks", {}).get("rollback_completed", False)),
        "rollback:probe_read_on_source": bool(post["probe_read_on_source"]),
        "rollback:probe_generation_preserved": bool(post["probe_generation_preserved"]),
        "rollback:probe_heartbeat_replicated": bool(post["probe_heartbeat_replicated"]),
        "rollback:post_cutover_update_replicated": bool(post["post_cutover_update_replicated"]),
        "rollback:source_target_fingerprint_match_after_rollback": bool(
            post["source_target_fingerprint_match_after_rollback"]
        ),
    }
    checks["all_gates_passed"] = all(checks.values())
    return checks
