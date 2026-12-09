from __future__ import annotations

import argparse
import json
import platform
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .memory import MemoryMeter, read_rss_bytes
from .migration import MigrationConfig, MigrationCoordinator
from .models import LIMIT_MEMORY_BYTES, RETENTION_DELAY_S, SessionRecord, deterministic_id
from .retention import RetentionQueue
from .transport import InProcessTransport
from .workload import WorkloadConfig, run_workload_case


def run_memory_retention_case(
    session_count: int = 7000,
    payload_bytes: int = 384,
    retention_delay_s: float = RETENTION_DELAY_S,
) -> dict[str, Any]:
    name = "memory_retention"
    rss_before = read_rss_bytes()
    base_ns = time.time_ns()

    transport = InProcessTransport(latency_s=0.0)
    retention = RetentionQueue(retention_delay_s)
    meter = MemoryMeter(LIMIT_MEMORY_BYTES)
    coordinator = MigrationCoordinator(
        MigrationConfig(
            migration_id="memory-retention-migration",
            source_instance_id="memory-source",
            target_instance_id="memory-target",
            retention_delay_s=retention_delay_s,
        ),
        transport=transport,
        retention=retention,
        meter=meter,
    )

    try:
        payload = "m" * payload_bytes
        for index in range(session_count):
            session_id = deterministic_id("sess", "memory-retention", index)
            coordinator.source.seed(
                SessionRecord(
                    session_id=session_id,
                    identity_id=f"memory-user-{index}",
                    request_id=f"memory-request-{index}",
                    login_key=f"memory-key-{index}",
                    generation=1,
                    roles=("user",),
                    created_at_ns=base_ns + index,
                    updated_at_ns=base_ns + index,
                    payload=payload,
                )
            )

        migration = coordinator.migrate(base_ns)
        rss_after_migration = read_rss_bytes()

        delay_ns = int(retention_delay_s * 1_000_000_000)
        before_deadline_ns = base_ns + delay_ns - 1_000_000_000
        before_batch = retention.reap_due(before_deadline_ns, coordinator.source)
        before_deadline = {
            "removed": before_batch.removed,
            "removed_count": len(before_batch.removed),
            "removed_bytes": before_batch.removed_bytes,
            "remaining_sessions": coordinator.source.count(),
        }

        after_deadline_ns = base_ns + delay_ns + 1_000_000_000
        after_batch = retention.reap_due(after_deadline_ns, coordinator.source)
        after_deadline = {
            "removed": after_batch.removed,
            "removed_count": len(after_batch.removed),
            "removed_bytes": after_batch.removed_bytes,
            "remaining_sessions": coordinator.source.count(),
        }

        rss_after = read_rss_bytes()
        rss_increment = max(0, rss_after - rss_before)
        peak_rss = max(rss_before, rss_after, rss_after_migration)
        ledger = meter.snapshot()

        checks = {
            "migration_completed": migration.get("error") is None
            and migration["phase"] == "active_target",
            "switch_within_10s": migration["checks"]["switch_within_10s"],
            "sessions_copied": migration["sessions_copied"] == session_count,
            "checksum_matches": bool(migration["checksum_match"]),
            "rss_memory_increment_within_128mb": rss_increment <= LIMIT_MEMORY_BYTES,
            "ledger_within_128mb": ledger["peak_charged_bytes"] <= LIMIT_MEMORY_BYTES,
            "old_sessions_retained_until_30m": (
                before_deadline["removed_count"] == 0
                and before_deadline["remaining_sessions"] == session_count
                and retention.delay_ns == int(RETENTION_DELAY_S * 1_000_000_000)
            ),
            "old_sessions_cleaned_after_30m": (
                after_deadline["removed_count"] == session_count
                and after_deadline["remaining_sessions"] == 0
            ),
        }
        checks["all_gates_passed"] = all(checks.values())

        return {
            "name": "memory-and-retention",
            "parameters": {
                "session_count": session_count,
                "payload_bytes": payload_bytes,
                "retention_delay_s": retention_delay_s,
            },
            "migration": migration,
            "memory": {
                "rss_before_bytes": rss_before,
                "rss_after_bytes": rss_after,
                "rss_increment_bytes": rss_increment,
                "rss_increment_mib": round(rss_increment / 1024 / 1024, 3),
                "peak_rss_bytes": peak_rss,
                "peak_rss_mib": round(peak_rss / 1024 / 1024, 3),
                "ledger": ledger,
                "limit_bytes": LIMIT_MEMORY_BYTES,
            },
            "retention": {
                "before_deadline": before_deadline,
                "after_deadline": after_deadline,
            },
            "checks": checks,
        }
    finally:
        coordinator.close()


def chaos_config(seed: int) -> WorkloadConfig:
    return WorkloadConfig(
        name=f"chaos-seed-{seed}",
        seed=seed,
        initial_sessions=220,
        payload_bytes=64,
        workers=6,
        heartbeats_per_session=1,
        duplicate_threads=12,
        transport_latency_s=0.0001,
        duplicate_deliveries=2,
        flaky_transport=True,
        run_rollback=True,
    )


def run_suite(
    output_path: str | Path | None = None,
    memory_sessions: int = 7000,
) -> dict[str, Any]:
    started = time.perf_counter()
    cases: dict[str, Any] = {
        "main": run_workload_case(WorkloadConfig()),
        "memory_retention": run_memory_retention_case(memory_sessions),
    }
    for seed in (7, 42, 2026):
        cases[f"chaos-seed-{seed}"] = run_workload_case(chaos_config(seed))

    checks: dict[str, bool] = {}
    for case_name, case in cases.items():
        for check_name, passed in case["checks"].items():
            checks[f"{case_name}:{check_name}"] = bool(passed)
    checks["suite_all_gates_passed"] = all(
        bool(value) for key, value in checks.items() if not key.endswith(":all_gates_passed")
    )

    report = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "python": platform.python_version(),
        "platform": platform.platform(),
        "wall_s": time.perf_counter() - started,
        "limits": {
            "switch_s": 10.0,
            "rollback_read_s": 5.0,
            "retention_delay_s": 1800.0,
            "memory_increment_bytes": LIMIT_MEMORY_BYTES,
        },
        "cases": cases,
        "checks": checks,
    }

    if output_path is not None:
        path = Path(output_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Session migration acceptance suite")
    parser.add_argument("--output", default="artifacts/acceptance-report.generated.json")
    parser.add_argument("--memory-sessions", type=int, default=7000)
    args = parser.parse_args(argv)

    report = run_suite(args.output, memory_sessions=args.memory_sessions)
    failed = [name for name, passed in report["checks"].items() if not passed]
    print(
        f"suite wall={report['wall_s']:.3f}s "
        f"cases={len(report['cases'])} failed_checks={len(failed)}"
    )
    if failed:
        for name in failed:
            print(f"FAIL {name}")
        return 1
    print("ALL_GATES_PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
