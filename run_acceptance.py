#!/usr/bin/env python3
"""Acceptance harness for the rollback-capable shard-split migration.

It exercises the same hard gates stated in the task:

* zero key omission and unique primary-key ownership after cutover,
* no duplicate or conflicting writes (token conflicts stay at zero),
* switch within 10 s and rollback within 5 s,
* migration within 30 min, throughput drop at most 20%,
* query p99 at most 120 ms.

Results are written to ``artifacts/shard-migration-report.json``.
"""

from __future__ import annotations

import json
import platform
import random
import sys
import time
from pathlib import Path

from shard_split import (
    AuditReport,
    ShardMigrator,
    ShardStore,
    audit_stores,
    percentile,
    run_load,
)

REQUIREMENTS = {
    "switch_limit_s": 10.0,
    "rollback_limit_s": 5.0,
    "migration_limit_s": 1800,
    "minimum_throughput_retention": 0.8,
    "query_p99_limit_ms": 120.0,
}

CONFIG = {
    "key_count": 6000,
    "threads": 8,
    "duration_s": 2.0,
    "read_ratio": 0.95,
    "storage_latency_ms": 0.5,
    "storage_jitter_ms": 0.2,
    "migration_rows_per_second": 3000.0,
    "partition_count": 16,
    "seed": 20261210,
    "correctness_keys": 1200,
    "correctness_threads": 10,
    "correctness_ops_per_thread": 500,
}


def make_stores(rng):
    old = ShardStore("old-shard",
                     storage_latency_ms=CONFIG["storage_latency_ms"],
                     storage_jitter_ms=CONFIG["storage_jitter_ms"])
    new = ShardStore("new-shard",
                     storage_latency_ms=CONFIG["storage_latency_ms"],
                     storage_jitter_ms=CONFIG["storage_jitter_ms"])
    migrator = ShardMigrator(
        old, new,
        partition_count=CONFIG["partition_count"],
        migration_rows_per_second=CONFIG["migration_rows_per_second"],
        rng=rng)
    return old, new, migrator


def seed_data(migrator: ShardMigrator, count: int) -> None:
    for index in range(count):
        migrator.client_write(
            f"key-{index:08d}", f"seed-value-{index}",
            idempotency_key=f"seed-{index}")


def latency_block(stats) -> dict:
    samples = stats.query_latency_ms
    return {
        "count": len(samples),
        "min_ms": round(min(samples), 6) if samples else 0.0,
        "mean_ms": round(sum(samples) / len(samples), 6) if samples else 0.0,
        "p50_ms": round(percentile(samples, 50), 6),
        "p95_ms": round(percentile(samples, 95), 6),
        "p99_ms": round(percentile(samples, 99), 6),
        "p999_ms": round(percentile(samples, 99.9), 6),
        "max_ms": round(max(samples), 6) if samples else 0.0,
    }


def service_latency_block(samples: list[float]) -> dict:
    return {
        "count": len(samples),
        "min_ms": round(min(samples), 6) if samples else 0.0,
        "mean_ms": round(sum(samples) / len(samples), 6) if samples else 0.0,
        "p50_ms": round(percentile(samples, 50), 6),
        "p95_ms": round(percentile(samples, 95), 6),
        "p99_ms": round(percentile(samples, 99), 6),
        "p999_ms": round(percentile(samples, 99.9), 6),
        "max_ms": round(max(samples), 6) if samples else 0.0,
    }


def performance_scenario(rng) -> dict:
    old, new, migrator = make_stores(rng)
    seed_data(migrator, CONFIG["key_count"])

    baseline = run_load(
        migrator, threads=CONFIG["threads"],
        key_space=CONFIG["key_count"],
        duration_s=CONFIG["duration_s"],
        read_ratio=CONFIG["read_ratio"],
        seed=CONFIG["seed"], label="baseline")

    migrator.begin_dual_write()
    migrator.start_migration()
    migration_load = run_load(
        migrator, threads=CONFIG["threads"],
        key_space=CONFIG["key_count"],
        duration_s=CONFIG["duration_s"],
        read_ratio=CONFIG["read_ratio"],
        seed=CONFIG["seed"] + 77, label="migration")

    migrator.wait_for_migration(timeout=REQUIREMENTS["migration_limit_s"])
    repairs = migrator.verify_and_repair()
    migration_duration_ms = migrator.migration_duration_ms()
    switch_ms = migrator.cut_over()
    post_cutover = audit_stores(old, new, authoritative="new-shard")
    rollback_ms = migrator.roll_back()
    post_rollback = audit_stores(old, new, authoritative="old-shard")

    retention = (migration_load.throughput_ops_s
                 / baseline.throughput_ops_s)
    return {
        "label": "performance",
        "repairs": repairs,
        "baseline": _load_block(baseline),
        "migration_load": _load_block(migration_load),
        "throughput_retention": retention,
        "throughput_drop_pct": (1.0 - retention) * 100.0,
        "query_p99_ms": percentile(migration_load.query_latency_ms, 99),
        "switch_duration_ms": switch_ms,
        "rollback_duration_ms": rollback_ms,
        "migration_duration_ms": migration_duration_ms,
        "cutover_generation": migrator.generation - 1,
        "rollback_generation": migrator.generation,
        "audit_after_cutover": post_cutover.as_dict(),
        "audit_after_rollback": post_rollback.as_dict(),
        "old_shard": old.stats_snapshot(),
        "new_shard": new.stats_snapshot(),
        "partitions": [p.as_dict() for p in migrator.partitions()],
        "final_phase": migrator.phase,
    }


def _load_block(stats) -> dict:
    return {
        "label": stats.label,
        "elapsed_s": stats.elapsed_s,
        "operations": stats.operations,
        "reads": stats.reads,
        "writes": stats.writes,
        "errors": stats.errors,
        "error_messages": stats.error_messages,
        "throughput_ops_s": stats.throughput_ops_s,
        "query_latency": latency_block(stats),
        "service_read_latency": service_latency_block(stats.read_latency_ms),
        "service_write_latency": service_latency_block(
            stats.write_latency_ms),
    }


def convergence_scenario(rng) -> dict:
    """Heavy write/delete pressure during migration then cutover."""
    old, new, migrator = make_stores(rng)
    key_count = CONFIG["correctness_keys"]
    seed_data(migrator, key_count)
    migrator.begin_dual_write()
    migrator.start_migration()

    operations = CONFIG["correctness_threads"] * \
        CONFIG["correctness_ops_per_thread"]
    duration = max(operations / 9000.0, 0.8)
    stats = run_load(
        migrator, threads=CONFIG["correctness_threads"],
        key_space=key_count, duration_s=duration,
        read_ratio=0.1, seed=CONFIG["seed"] + 31,
        label="convergence", delete_ratio=0.05)

    migrator.wait_for_migration(timeout=REQUIREMENTS["migration_limit_s"])
    migrator.verify_and_repair()
    switch_ms = migrator.cut_over()
    audit = audit_stores(old, new, authoritative="new-shard")

    mismatches = []
    old_snapshot = old.snapshot()
    new_snapshot = new.snapshot()
    for key in sorted(set(old_snapshot) | set(new_snapshot)):
        left = old_snapshot.get(key)
        right = new_snapshot.get(key)
        if left is None or right is None:
            mismatches.append(key)
            continue
        if (left.value, left.version, left.tombstone) != \
                (right.value, right.version, right.tombstone):
            mismatches.append(key)

    live_keys = sum(1 for record in new_snapshot.values()
                    if not record.tombstone)
    return {
        "operations": stats.operations,
        "worker_errors": stats.error_messages,
        "expected_keys": live_keys,
        "final_value_mismatches": mismatches,
        "final_value_mismatch_count": len(mismatches),
        "cutover_duration_ms": switch_ms,
        "audit": audit.as_dict(),
        "store_stats": {
            "old": old.stats_snapshot(),
            "new": new.stats_snapshot(),
        },
    }


def rollback_interleaving_scenario(rng) -> dict:
    """Roll back while writers are active; old shard must stay authoritative."""
    from shard_split import LoadWorker, LoadStats

    old, new, migrator = make_stores(rng)
    key_count = 600
    seed_data(migrator, key_count)
    migrator.begin_dual_write()
    migrator.start_migration()

    import threading
    stats = LoadStats(label="rollback-interleave")
    workers = [
        LoadWorker(
            migrator, key_count, read_ratio=0.5, duration_s=3.0,
            seed=CONFIG["seed"] + 91 + index, stats=stats)
        for index in range(CONFIG["correctness_threads"])
    ]
    for worker in workers:
        worker.start()
    time.sleep(0.25)
    rollback_ms = migrator.roll_back()
    post_write = migrator.client_write(
        "key-post-rollback", "post", idempotency_key="post-rollback-1")
    for worker in workers:
        worker.join()

    audit = audit_stores(old, new, authoritative="old-shard")
    old_snapshot = old.snapshot()
    new_snapshot = new.snapshot()
    old_value_mismatch_count = 0
    for key, old_record in old_snapshot.items():
        new_record = new_snapshot.get(key)
        if new_record is None:
            continue
        if new_record.version > old_record.version:
            old_value_mismatch_count += 1

    post_record = old.read("key-post-rollback")
    return {
        "writer_operations": stats.operations,
        "worker_errors": stats.error_messages,
        "rollback_duration_ms": rollback_ms,
        "phase_after_rollback": migrator.phase,
        "post_rollback_owner": "old-shard",
        "post_rollback_record_ok": post_record is not None
        and post_record.value == "post",
        "post_rollback_write_accepted": post_write.accepted,
        "old_value_mismatch_count": old_value_mismatch_count,
        "audit": audit.as_dict(),
    }


def evaluate_gates(performance: dict, convergence: dict,
                   rollback_case: dict) -> dict:
    cutover_audit = performance["audit_after_cutover"]
    return {
        "zero_key_omission_after_cutover":
            cutover_audit["missing_in_new_count"] == 0
            and convergence["audit"]["missing_in_new_count"] == 0,
        "unique_primary_key_ownership":
            cutover_audit["ownership_conflict_count"] == 0
            and cutover_audit["duplicate_primary_key_count"] == 0
            and convergence["audit"]["ownership_conflict_count"] == 0,
        "zero_duplicate_or_conflicting_writes":
            cutover_audit["store_token_conflict_count"] == 0
            and performance["old_shard"]["write_token_conflicts"] == 0
            and performance["new_shard"]["write_token_conflicts"] == 0,
        "switch_within_10_seconds":
            performance["switch_duration_ms"]
            < REQUIREMENTS["switch_limit_s"] * 1000.0,
        "rollback_within_5_seconds":
            max(performance["rollback_duration_ms"],
                rollback_case["rollback_duration_ms"])
            < REQUIREMENTS["rollback_limit_s"] * 1000.0,
        "migration_within_30_minutes":
            performance["migration_duration_ms"]
            < REQUIREMENTS["migration_limit_s"] * 1000.0,
        "throughput_drop_at_most_20_percent":
            performance["throughput_retention"]
            >= REQUIREMENTS["minimum_throughput_retention"],
        "query_p99_at_most_120_ms":
            performance["query_p99_ms"]
            <= REQUIREMENTS["query_p99_limit_ms"],
    }


def main() -> int:
    started = time.time()
    rng = random.Random(CONFIG["seed"])
    performance = performance_scenario(random.Random(CONFIG["seed"] + 1))
    convergence = convergence_scenario(random.Random(CONFIG["seed"] + 2))
    rollback_case = rollback_interleaving_scenario(
        random.Random(CONFIG["seed"] + 3))
    gates = evaluate_gates(performance, convergence, rollback_case)
    gates["all_passed"] = all(
        value for key, value in gates.items() if key != "all_passed")

    report = {
        "uid": "4-0032",
        "generated_at_utc": time.strftime(
            "%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "duration_s": time.time() - started,
        "environment": {
            "python": platform.python_version(),
            "platform": platform.platform(),
            "machine": platform.machine(),
            "implementation": platform.python_implementation(),
        },
        "requirements": REQUIREMENTS,
        "config": CONFIG,
        "performance": performance,
        "convergence_stress": convergence,
        "rollback_interleaving": rollback_case,
        "gates": gates,
    }

    output_dir = Path("artifacts")
    output_dir.mkdir(exist_ok=True)
    output_path = output_dir / "shard-migration-report.json"
    output_path.write_text(
        json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(gates, indent=2, ensure_ascii=False))
    print(f"report written to {output_path}")
    return 0 if gates["all_passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
