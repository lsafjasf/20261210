from __future__ import annotations

import unittest

from crossdb_migrate import (
    FieldSpec,
    MigrationError,
    MigrationLimits,
    MigrationOrchestrator,
    MigrationState,
    Operation,
    SchemaSpec,
    UnknownDatabaseVersion,
    VersionIdentity,
    VersionRegistry,
    VersionSpec,
)
from crossdb_migrate.models import StorageEstimate


def schema() -> SchemaSpec:
    return SchemaSpec(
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


def registry() -> VersionRegistry:
    result = VersionRegistry()
    features = frozenset({"shadow_read", "dual_write", "transactional_cutover"})
    result.register(
        VersionSpec(VersionIdentity("mysql", "8.0.36"), schema(), features)
    )
    result.register(
        VersionSpec(VersionIdentity("postgresql", "16.3"), schema(), features)
    )
    return result


class Store:
    def __init__(self, *, read_value: object = None) -> None:
        self.read_value = read_value
        self.values: dict[str, object] = {}
        self.writes = 0
        self.fenced = False
        self.active = True

    def execute(self, operation: Operation) -> object:
        if operation.kind == "read":
            return self.read_value
        if self.fenced:
            raise RuntimeError("source writes are fenced")
        self.writes += 1
        self.values[operation.statement] = operation.parameters["value"]
        return None


class FakeClock:
    def __init__(self) -> None:
        self.value = 0.0

    def __call__(self) -> float:
        return self.value


class MigrationTests(unittest.TestCase):
    def make_orchestrator(
        self,
        *,
        source_value: object = None,
        target_value: object = None,
        limits: MigrationLimits | None = None,
        clock: object | None = None,
        checkpoint: object | None = None,
    ) -> tuple[MigrationOrchestrator, Store, Store]:
        source = Store(read_value=source_value)
        target = Store(read_value=target_value)
        orchestrator = MigrationOrchestrator(
            registry=registry(),
            source_identity=VersionIdentity("mysql", "8.0.36"),
            target_identity=VersionIdentity("postgresql", "16.3"),
            source_store=source,
            target_store=target,
            limits=limits or MigrationLimits(),
            clock=clock or __import__("time").monotonic,
            fence_source=lambda: setattr(source, "fenced", True),
            unfence_source=lambda: setattr(source, "fenced", False),
            target_checkpoint=checkpoint,
        )
        return orchestrator, source, target

    def reach_validated(
        self, orchestrator: MigrationOrchestrator
    ) -> None:
        report = orchestrator.preflight(StorageEstimate(1000, 200))
        self.assertTrue(report.ok)
        orchestrator.start_shadow()
        for index in range(100):
            orchestrator.read(Operation("read", "q", {"index": index}))
        validation = orchestrator.validate()
        self.assertTrue(validation.ok, [check.message for check in validation.checks])

    def test_end_to_end_switch(self) -> None:
        orchestrator, source, target = self.make_orchestrator(
            source_value={"total": 100},
            target_value={"total": 100},
        )
        self.reach_validated(orchestrator)

        window = orchestrator.start_dual_write(base_duration_s=60)
        self.assertEqual(window.total_duration_s, 60)
        extended = orchestrator.extend_dual_write(300)
        self.assertEqual(extended.extension_s, 300)
        with self.assertRaises(ValueError):
            orchestrator.extend_dual_write(1)

        orchestrator.write(Operation("write", "q", {"value": "first"}))
        orchestrator.write(Operation("write", "q", {"value": "second"}))
        cutover = orchestrator.cutover()

        self.assertTrue(cutover.switched)
        self.assertLess(cutover.elapsed_ms, 10_000)
        self.assertEqual(cutover.dual_write.mirrored_writes, 2)
        self.assertEqual(target.values["q"], "second")
        self.assertEqual(source.writes, 2)
        self.assertEqual(orchestrator.state, MigrationState.COMPLETE)
        orchestrator.write(Operation("write", "q", {"value": "after"}))
        self.assertEqual(target.values["q"], "after")
        self.assertEqual(source.writes, 2)
        self.assertEqual(orchestrator.read(Operation("read", "q")), {"total": 100})
        orchestrator.close()

    def test_shadow_mismatch_prevents_validation(self) -> None:
        orchestrator, _, _ = self.make_orchestrator(
            source_value={"total": 100},
            target_value={"total": 101},
        )
        report = orchestrator.preflight(StorageEstimate(1000, 200))
        self.assertTrue(report.ok)
        orchestrator.start_shadow()
        for index in range(100):
            orchestrator.read(Operation("read", "q", {"index": index}))
        validation = orchestrator.validate()
        self.assertFalse(validation.ok)
        shadow_check = next(
            check for check in validation.checks if check.name == "shadow_semantics"
        )
        self.assertEqual(shadow_check.details["mismatches"], 100)
        self.assertEqual(orchestrator.state, MigrationState.SHADOWING)
        orchestrator.close()

    def test_storage_over_budget_stops_preflight(self) -> None:
        orchestrator, _, _ = self.make_orchestrator()
        report = orchestrator.preflight(StorageEstimate(1000, 301))
        self.assertFalse(report.ok)
        self.assertEqual(orchestrator.state, MigrationState.NEW)
        with self.assertRaises(MigrationError):
            orchestrator.start_shadow()
        orchestrator.close()

    def test_identical_source_and_target_cannot_pass_preflight(self) -> None:
        source = Store()
        registry = VersionRegistry()
        identity = VersionIdentity("mysql", "8.0.36")
        registry.register(
            VersionSpec(
                identity,
                schema(),
                frozenset(
                    {"shadow_read", "dual_write", "transactional_cutover"}
                ),
            )
        )
        orchestrator = MigrationOrchestrator(
            registry=registry,
            source_identity=identity,
            target_identity=identity,
            source_store=source,
            target_store=Store(),
        )
        report = orchestrator.preflight(StorageEstimate(1000, 200))
        self.assertFalse(report.ok)
        self.assertTrue(
            any(item.startswith("version_pair:") for item in report.blockers)
        )
        orchestrator.close()

    def test_unknown_version_has_no_fallback(self) -> None:
        orchestrator, _, _ = self.make_orchestrator()
        orchestrator._target_identity = VersionIdentity("postgresql", "16.4")
        with self.assertRaises(UnknownDatabaseVersion):
            orchestrator.preflight(StorageEstimate(1000, 200))
        orchestrator.close()

    def test_cutover_deadline_rolls_back_to_source(self) -> None:
        clock = FakeClock()

        def late_checkpoint() -> bool:
            clock.value = 11.0
            return True

        orchestrator, source, _ = self.make_orchestrator(
            source_value={"total": 100},
            target_value={"total": 100},
            clock=clock,
            checkpoint=late_checkpoint,
        )
        self.reach_validated(orchestrator)
        orchestrator.start_dual_write(base_duration_s=600)
        orchestrator.write(Operation("write", "q", {"value": "x"}))
        with self.assertRaises(MigrationError) as context:
            orchestrator.cutover()
        self.assertIn("deadline", str(context.exception))
        self.assertEqual(orchestrator.state, MigrationState.ROLLED_BACK)
        self.assertFalse(source.fenced)
        self.assertEqual(
            orchestrator.read(Operation("read", "q")), {"total": 100}
        )
        orchestrator.close()


if __name__ == "__main__":
    unittest.main()
