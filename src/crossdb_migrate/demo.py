"""End-to-end in-memory demonstration used by the CLI and sanity checks."""

from __future__ import annotations

from dataclasses import dataclass

from .migration import MigrationOrchestrator
from .models import (
    FieldSpec,
    MigrationLimits,
    SchemaSpec,
    StorageEstimate,
    VersionIdentity,
    VersionSpec,
)
from .runtime import Operation
from .versions import VersionRegistry


class MemoryStore:
    def __init__(self, value: object) -> None:
        self.value = value
        self.fenced = False
        self.writes = 0

    def execute(self, operation: Operation) -> object:
        if operation.kind == "read":
            return self.value
        if self.fenced:
            raise RuntimeError("source writes are fenced")
        self.writes += 1
        self.value = operation.parameters["value"]
        return None


@dataclass(frozen=True, slots=True)
class DemoResult:
    preflight_ok: bool
    validation_ok: bool
    source_p99_ms: float | None
    target_p99_ms: float | None
    extension_s: float
    cutover_elapsed_ms: float
    mirrored_writes: int
    final_state: str


def run_demo(reads: int = 100) -> DemoResult:
    schema = SchemaSpec(
        "orders",
        (
            FieldSpec("id", "integer", bit_width=64),
            FieldSpec(
                "total",
                "decimal",
                precision=18,
                scale=2,
                unit="currency:CNY",
            ),
            FieldSpec(
                "status",
                "enum",
                enum_codes=((1, "pending"), (2, "paid")),
            ),
        ),
    )
    features = frozenset(
        {"shadow_read", "dual_write", "transactional_cutover"}
    )
    registry = VersionRegistry()
    registry.register(
        VersionSpec(VersionIdentity("mysql", "8.0.36"), schema, features)
    )
    registry.register(
        VersionSpec(VersionIdentity("postgresql", "16.3"), schema, features)
    )
    limits = MigrationLimits()
    source = MemoryStore({"id": 1, "total": "100.00", "status": 2})
    target = MemoryStore({"id": 1, "total": "100.00", "status": 2})
    orchestrator = MigrationOrchestrator(
        registry=registry,
        source_identity=VersionIdentity("mysql", "8.0.36"),
        target_identity=VersionIdentity("postgresql", "16.3"),
        source_store=source,
        target_store=target,
        limits=limits,
        fence_source=lambda: setattr(source, "fenced", True),
        unfence_source=lambda: setattr(source, "fenced", False),
        target_checkpoint=lambda: source.value == target.value,
    )
    try:
        preflight = orchestrator.preflight(StorageEstimate(1_000_000, 250_000))
        if not preflight.ok:
            raise RuntimeError(f"preflight blocked: {preflight.blockers}")
        orchestrator.start_shadow()
        for _ in range(reads):
            orchestrator.read(Operation("read", "orders"))
        validation = orchestrator.validate()
        if not validation.ok:
            failed = [
                check.message for check in validation.checks if not check.passed
            ]
            raise RuntimeError(f"validation blocked: {failed}")
        orchestrator.start_dual_write(base_duration_s=60)
        window = orchestrator.extend_dual_write(300)
        orchestrator.write(
            Operation(
                "write",
                "orders",
                {"value": {"id": 1, "total": "110.00", "status": 2}},
            )
        )
        cutover = orchestrator.cutover()
        return DemoResult(
            preflight_ok=preflight.ok,
            validation_ok=validation.ok,
            source_p99_ms=orchestrator.read_latency.p99_ms(),
            target_p99_ms=orchestrator.target_latency.p99_ms(),
            extension_s=window.extension_s,
            cutover_elapsed_ms=cutover.elapsed_ms,
            mirrored_writes=cutover.dual_write.mirrored_writes,
            final_state=orchestrator.state.value,
        )
    finally:
        orchestrator.close()
