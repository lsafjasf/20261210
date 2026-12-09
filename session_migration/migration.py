from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Any

from .memory import MemoryMeter
from .models import (
    LIMIT_MEMORY_BYTES,
    LIMIT_ROLLBACK_READ_S,
    LIMIT_SWITCH_S,
    RETENTION_DELAY_S,
    MigrationPhase,
    canonical_json,
    monotonic_s,
    time_ns,
)
from .replication import OrderedReplicator
from .retention import RetentionQueue
from .store import SessionStore
from .transport import InProcessTransport, TransportError


class MigrationError(RuntimeError):
    pass


@dataclass
class MigrationConfig:
    migration_id: str = "session-migration"
    source_instance_id: str = "instance-a"
    target_instance_id: str = "instance-b"
    retention_delay_s: float = RETENTION_DELAY_S
    switch_limit_s: float = LIMIT_SWITCH_S
    rollback_read_limit_s: float = LIMIT_ROLLBACK_READ_S
    memory_limit_bytes: int = LIMIT_MEMORY_BYTES


class MigrationResult(dict[str, Any]):
    pass


class MigrationCoordinator:
    def __init__(
        self,
        config: MigrationConfig | None = None,
        transport: InProcessTransport | None = None,
        retention: RetentionQueue | None = None,
        meter: MemoryMeter | None = None,
    ) -> None:
        self.config = config or MigrationConfig()
        self.source = SessionStore(self.config.source_instance_id)
        self.target = SessionStore(self.config.target_instance_id)
        self.transport = transport or InProcessTransport()
        self.retention = retention or RetentionQueue(self.config.retention_delay_s)
        self.meter = meter or MemoryMeter(self.config.memory_limit_bytes)
        self.active: SessionStore = self.source
        self.phase = MigrationPhase.INITIAL
        self.replicator: OrderedReplicator | None = None
        self._order_lock = threading.RLock()
        self.result: MigrationResult | None = None
        self.cutover_retries = 0

    def migrate(self, now_ns: int | None = None) -> MigrationResult:
        started = monotonic_s()
        base_ns = time_ns() if now_ns is None else now_ns
        self.phase = MigrationPhase.SNAPSHOT
        snapshot_started = monotonic_s()
        snapshot = self.source.snapshot(self.config.migration_id, base_ns)

        copied = 0
        for attempt in range(3):
            try:
                copied = self.transport.send_snapshot(
                    snapshot,
                    lambda data: self.target.load_snapshot(type(snapshot).from_dict(data)),
                )
                break
            except TransportError as exc:
                self.cutover_retries += 1
                if attempt == 2:
                    raise MigrationError("snapshot transfer failed after retries") from exc

        snapshot_elapsed = monotonic_s() - snapshot_started
        checksum_match = self.source.fingerprint() == self.target.fingerprint()
        if not checksum_match:
            raise MigrationError("snapshot checksum mismatch")

        self.phase = MigrationPhase.CATCHING_UP
        catchup_elapsed = 0.0

        charged_bytes = sum(len(canonical_json(value)) + 256 for value in snapshot.sessions)
        self.meter.charge(f"snapshot:{self.config.migration_id}", charged_bytes)

        retention_count = 0
        for session_id in self.source.session_ids():
            record = self.source.read(session_id)
            self.retention.schedule(
                session_id,
                self.source.instance_id,
                record.encoded_size() + 128,
                now_ns=base_ns,
            )
            retention_count += 1

        cutover_started = monotonic_s()
        self.active = self.target
        self.target.phase = MigrationPhase.ACTIVE_TARGET
        self.phase = MigrationPhase.ACTIVE_TARGET
        cutover_elapsed = monotonic_s() - cutover_started
        elapsed = monotonic_s() - started

        self.replicator = OrderedReplicator(self.transport, self.source)
        self.replicator.start()

        checks = {
            "switch_within_10s": elapsed <= self.config.switch_limit_s,
            "cutover_within_10s": cutover_elapsed <= self.config.switch_limit_s,
            "state_checksum_matches": checksum_match,
            "retention_delay_30m": self.retention.delay_ns == int(RETENTION_DELAY_S * 1_000_000_000),
            "memory_within_128mb": self.meter.within_limit(),
            "no_migration_error": True,
        }
        self.result = MigrationResult(
            migration_id=self.config.migration_id,
            source_instance_id=self.config.source_instance_id,
            target_instance_id=self.config.target_instance_id,
            phase=self.phase.value,
            elapsed_s=elapsed,
            cutover_elapsed_s=cutover_elapsed,
            snapshot_elapsed_s=snapshot_elapsed,
            catchup_elapsed_s=catchup_elapsed,
            sessions_copied=copied,
            operations_replayed=0,
            source_origin_seq=snapshot.cursor_seq,
            target_local_cursor=self.target.snapshot_cursor,
            checksum_match=checksum_match,
            retention_delay_s=self.config.retention_delay_s,
            retention_scheduled_count=retention_count,
            memory=self.meter.snapshot(),
            transport=self.transport.stats(),
            error=None,
            checks=checks,
        )
        return self.result

    def login(self, request: Any):
        with self._order_lock:
            outcome = self.active.login(request)
            if outcome.operation is not None and self.replicator is not None:
                self.replicator.submit(outcome.operation)
            return outcome

    def heartbeat(self, session_id: str):
        with self._order_lock:
            record, operation = self.active.heartbeat(session_id)
            if self.replicator is not None:
                self.replicator.submit(operation)
            return record, operation

    def advance_generation(self, session_id: str, generation: int, roles: tuple[str, ...] | None = None):
        with self._order_lock:
            record, operation = self.active.advance_generation(session_id, generation, roles)
            if self.replicator is not None:
                self.replicator.submit(operation)
            return record, operation

    def drain_replication(self) -> None:
        if self.replicator is not None:
            self.replicator.drain()

    def fingerprints_match(self) -> bool:
        return self.source.fingerprint() == self.target.fingerprint()

    def rollback(self, probe_session_id: str | None = None) -> dict[str, Any]:
        started = monotonic_s()
        self.phase = MigrationPhase.ROLLING_BACK
        self.drain_replication()
        if not self.fingerprints_match():
            raise MigrationError("cannot roll back: fingerprints differ")

        self.active = self.source
        self.source.phase = MigrationPhase.ACTIVE_SOURCE
        self.target.phase = MigrationPhase.INITIAL
        self.phase = MigrationPhase.ACTIVE_SOURCE

        read_delay_s = 0.0
        probe_generation: int | None = None
        if probe_session_id is not None:
            read_started = monotonic_s()
            probe = self.source.read(probe_session_id)
            read_delay_s = monotonic_s() - read_started
            probe_generation = probe.generation

        elapsed = monotonic_s() - started
        rollback_id = f"rb-{canonical_json([self.config.migration_id, time_ns()]).hex()[:16]}"
        return {
            "rollback_id": rollback_id,
            "elapsed_s": elapsed,
            "probe_session_id": probe_session_id or "",
            "read_delay_s": read_delay_s,
            "probe_generation": probe_generation,
            "operations_replayed": 0,
            "source_session_count": self.source.count(),
            "target_session_count": self.target.count(),
            "phase": self.phase.value,
            "error": None,
            "checks": {
                "rollback_read_new_session_within_5s": read_delay_s <= LIMIT_ROLLBACK_READ_S,
                "rollback_completed": True,
            },
        }

    def refresh_report(self) -> MigrationResult:
        if self.result is None:
            raise MigrationError("migration has not run")
        self.result["phase"] = self.phase.value
        self.result["memory"] = self.meter.snapshot()
        self.result["transport"] = self.transport.stats()
        self.result["checks"]["memory_within_128mb"] = self.meter.within_limit()
        return self.result

    def close(self) -> None:
        if self.replicator is not None:
            self.replicator.close()
