from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from typing import Any

from .migration import MigrationConfig, MigrationCoordinator
from .memory import MemoryMeter
from .metrics import Metrics
from .models import LoginRequest, SessionRecord, deterministic_id, monotonic_s, time_ns
from .retention import RetentionQueue
from .transport import InProcessTransport
from .verification import build_case_checks, rollback_and_verify, verify_replicated_state


class WorkloadReport(dict[str, Any]):
    pass


@dataclass
class WorkloadConfig:
    name: str = "main"
    seed: int = 20261210
    initial_sessions: int = 900
    payload_bytes: int = 256
    workers: int = 12
    heartbeats_per_session: int = 2
    duplicate_threads: int = 24
    transport_latency_s: float = 0.0002
    duplicate_deliveries: int = 1
    flaky_transport: bool = False
    run_rollback: bool = True
    retention_delay_s: float = 1800.0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _error_text(exc: BaseException) -> str:
    return f"{type(exc).__name__}: {exc}"


def _run_thread_group(
    size: int,
    worker: Any,
    max_workers: int | None = None,
) -> list[Any]:
    results: list[Any] = []
    with ThreadPoolExecutor(max_workers=max_workers or size) as executor:
        futures = [executor.submit(worker, index) for index in range(size)]
        for future in futures:
            results.append(future.result())
    return results


COUNTER_NAMES = (
    "login_calls",
    "login_created",
    "login_replays",
    "login_key_reuses",
    "read_calls",
    "write_calls",
    "cutover_retries",
    "transport_duplicates",
    "missing_sessions",
    "duplicate_sessions",
)

LATENCY_NAMES = ("login", "read", "write", "migration", "rollback_read")


def run_workload_case(config: WorkloadConfig) -> dict[str, Any]:
    metrics = Metrics(COUNTER_NAMES)
    heartbeat_errors: list[str] = []
    thread_errors: list[str] = []

    transport = InProcessTransport(
        latency_s=config.transport_latency_s,
        duplicate_deliveries=config.duplicate_deliveries,
        flaky_transport=config.flaky_transport,
    )
    retention = RetentionQueue(config.retention_delay_s)
    meter = MemoryMeter()
    migration_config = MigrationConfig(
        migration_id=f"{config.name}-migration",
        retention_delay_s=config.retention_delay_s,
    )
    coordinator = MigrationCoordinator(migration_config, transport, retention, meter)

    base_ns = time_ns()
    initial_ids: list[str] = []
    payload = "s" * config.payload_bytes
    for index in range(config.initial_sessions):
        session_id = deterministic_id("sess", config.name, config.seed, index)
        initial_ids.append(session_id)
        record = SessionRecord(
            session_id=session_id,
            identity_id=f"user-{config.seed}-{index}",
            request_id=f"seed-request-{config.name}-{index}",
            login_key=f"seed-key-{config.name}-{index}",
            generation=1,
            roles=("user", "session-member"),
            created_at_ns=base_ns + index,
            updated_at_ns=base_ns + index,
            payload=payload,
        )
        coordinator.source.seed(record)

    try:
        with metrics.time("migration"):
            migration = coordinator.migrate(base_ns)
        metrics.increment("cutover_retries", coordinator.cutover_retries)
        workload_started = monotonic_s()

        def heartbeat_worker(worker_index: int) -> None:
            try:
                for index in range(worker_index, config.initial_sessions, config.workers):
                    session_id = initial_ids[index]
                    for _ in range(config.heartbeats_per_session):
                        with metrics.time("write"):
                            coordinator.heartbeat(session_id)
                        metrics.increment("write_calls")
            except BaseException as exc:
                message = _error_text(exc)
                heartbeat_errors.append(message)
                thread_errors.append(message)

        _run_thread_group(config.workers, heartbeat_worker, max_workers=config.workers)

        duplicate_request_id = f"{config.name}:duplicate-request"
        duplicate_key = f"{config.name}:duplicate-key"
        duplicate_barrier = threading.Barrier(config.duplicate_threads)
        duplicate_ids: list[str] = []
        duplicate_lock = threading.Lock()

        def duplicate_worker(_index: int) -> None:
            try:
                duplicate_barrier.wait(timeout=10.0)
                request = LoginRequest(
                    request_id=duplicate_request_id,
                    login_key=duplicate_key,
                    identity_id=f"{config.name}:duplicate-identity",
                    generation=1,
                    roles=("user",),
                    payload="d" * min(64, max(16, config.payload_bytes // 4)),
                )
                with metrics.time("login"):
                    outcome = coordinator.login(request)
                metrics.increment("login_calls")
                if outcome.created:
                    metrics.increment("login_created")
                if outcome.replayed:
                    metrics.increment("login_replays")
                if outcome.key_reused:
                    metrics.increment("login_key_reuses")
                with duplicate_lock:
                    duplicate_ids.append(outcome.session.session_id)
            except BaseException as exc:
                thread_errors.append(_error_text(exc))

        _run_thread_group(
            config.duplicate_threads,
            duplicate_worker,
            max_workers=config.duplicate_threads,
        )

        key_reuse_size = config.workers
        key_barrier = threading.Barrier(key_reuse_size)
        key_reuse_ids: list[str] = []
        key_lock = threading.Lock()

        def key_reuse_worker(index: int) -> None:
            try:
                key_barrier.wait(timeout=10.0)
                request = LoginRequest(
                    request_id=f"{config.name}:key-request-{index}",
                    login_key=f"{config.name}:reuse-key",
                    identity_id=f"{config.name}:reuse-identity",
                    generation=1,
                    roles=("user",),
                    payload="k" * min(64, max(16, config.payload_bytes // 4)),
                )
                with metrics.time("login"):
                    outcome = coordinator.login(request)
                metrics.increment("login_calls")
                if outcome.created:
                    metrics.increment("login_created")
                if outcome.replayed:
                    metrics.increment("login_replays")
                if outcome.key_reused:
                    metrics.increment("login_key_reuses")
                with key_lock:
                    key_reuse_ids.append(outcome.session.session_id)
            except BaseException as exc:
                thread_errors.append(_error_text(exc))

        _run_thread_group(key_reuse_size, key_reuse_worker, max_workers=key_reuse_size)
        workload_elapsed = monotonic_s() - workload_started

        probe_id = f"{config.name}:rollback-probe"
        probe_request = LoginRequest(
            request_id=f"{config.name}:probe-request",
            login_key=f"{config.name}:probe-key",
            identity_id=f"{config.name}:probe-identity",
            generation=1,
            roles=("user", "audit"),
            payload="probe",
            session_id=probe_id,
        )
        probe_outcome = coordinator.login(probe_request)
        metrics.increment("login_calls")
        if probe_outcome.created:
            metrics.increment("login_created")
        coordinator.heartbeat(probe_id)
        coordinator.drain_replication()
        migration = coordinator.refresh_report()

        verification = verify_replicated_state(
            coordinator,
            initial_ids,
            duplicate_ids,
            key_reuse_ids,
            probe_id,
        )

        rollback: dict[str, Any] = {}
        if config.run_rollback:
            rollback = rollback_and_verify(coordinator, probe_id, metrics)
            verification["post_cutover"][
                "source_target_fingerprint_match_after_rollback"
            ] = coordinator.fingerprints_match()

        metrics.increment("transport_duplicates", transport.duplicate_deliveries_seen)
        metrics.increment("missing_sessions", verification["missing_count"])
        metrics.increment("duplicate_sessions", len(verification["duplicate_login_groups"]))

        workload_report = {
            "heartbeat_calls": config.initial_sessions * config.heartbeats_per_session,
            "heartbeat_errors": heartbeat_errors,
            "duplicate_request_calls": config.duplicate_threads,
            "duplicate_request_unique_sessions": len(set(duplicate_ids)),
            "key_reuse_calls": key_reuse_size,
            "key_reuse_unique_sessions": len(set(key_reuse_ids)),
            "thread_errors": thread_errors,
            "elapsed_s": workload_elapsed,
        }
        case = {
            "name": config.name,
            "config": config.to_dict(),
            "migration": migration,
            "workload": workload_report,
            "verification": verification,
            "rollback": rollback,
            "metrics": {
                "counters": metrics.counters_snapshot(),
                "latency_ms": metrics.latency_snapshots(LATENCY_NAMES),
            },
        }
        case["checks"] = build_case_checks(case)
        return case
    finally:
        coordinator.close()
