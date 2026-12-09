"""Migration state machine with guarded validation and bounded cutover."""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from enum import Enum

from .gates import (
    GateReport,
    GateStatus,
    ReadLatencyGate,
    ShadowGate,
    StorageGate,
)
from .models import MigrationLimits, StorageEstimate, VersionIdentity, VersionSpec
from .runtime import (
    DualWriteRouter,
    DualWriteStats,
    DualWriteWindow,
    DualWriteWindowStatus,
    Operation,
    ShadowStats,
    ShadowTraffic,
    Store,
)
from .schema import CompatibilityReport, check_compatibility
from .versions import VersionRegistry


class MigrationState(str, Enum):
    NEW = "new"
    PREFLIGHT_PASSED = "preflight_passed"
    SHADOWING = "shadowing"
    VALIDATED = "validated"
    DUAL_WRITE = "dual_write"
    CUTOVER = "cutover"
    COMPLETE = "complete"
    FAILED = "failed"
    ROLLED_BACK = "rolled_back"


class MigrationError(RuntimeError):
    def __init__(self, message: str, state: MigrationState) -> None:
        self.state = state
        super().__init__(message)


@dataclass(frozen=True, slots=True)
class PreflightReport:
    source: VersionSpec
    target: VersionSpec
    compatibility: CompatibilityReport
    checks: tuple[GateReport, ...]

    @property
    def ok(self) -> bool:
        return self.compatibility.ok and all(check.passed for check in self.checks)

    @property
    def blockers(self) -> tuple[str, ...]:
        items = [
            f"{finding.code}:{finding.field or '-'}"
            for finding in self.compatibility.blockers
        ]
        items.extend(
            f"{check.name}:{check.message}"
            for check in self.checks
            if not check.passed
        )
        return tuple(items)


@dataclass(frozen=True, slots=True)
class ValidationReport:
    checks: tuple[GateReport, ...]
    shadow: ShadowStats

    @property
    def ok(self) -> bool:
        return all(check.passed for check in self.checks)


@dataclass(frozen=True, slots=True)
class CutoverReport:
    elapsed_ms: float
    dual_write: DualWriteStats
    switched: bool


class MigrationOrchestrator:
    """Coordinates preflight, shadowing, dual-write, and atomic routing."""

    def __init__(
        self,
        *,
        registry: VersionRegistry,
        source_identity: VersionIdentity,
        target_identity: VersionIdentity,
        source_store: Store,
        target_store: Store,
        limits: MigrationLimits | None = None,
        latency_gate: ReadLatencyGate | None = None,
        validation_timeout_s: float = 30.0,
        fence_source: Callable[[], None] | None = None,
        unfence_source: Callable[[], None] | None = None,
        target_checkpoint: Callable[[], bool] | None = None,
        activate_target: Callable[[], None] | None = None,
        deactivate_target: Callable[[], None] | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._registry = registry
        self._source_identity = source_identity
        self._target_identity = target_identity
        self._source = source_store
        self._target = target_store
        self._limits = limits or MigrationLimits()
        self._validation_timeout_s = validation_timeout_s
        self._fence_source = fence_source or (lambda: None)
        self._unfence_source = unfence_source or (lambda: None)
        self._target_checkpoint = target_checkpoint
        self._activate_target_cb = activate_target or (lambda: None)
        self._deactivate_target_cb = deactivate_target or (lambda: None)
        self._clock = clock

        self._lock = threading.RLock()
        self._write_lock = threading.Lock()
        self._state = MigrationState.NEW
        self._primary: Store = source_store
        self._preflight: PreflightReport | None = None
        self._shadow: ShadowTraffic | None = None
        self._router: DualWriteRouter | None = None
        self._window: DualWriteWindow | None = None
        self._cutover_report: CutoverReport | None = None
        self._last_validation: ValidationReport | None = None

        self.read_latency = latency_gate or ReadLatencyGate(self._limits)
        self.target_latency = ReadLatencyGate(self._limits)

    @property
    def state(self) -> MigrationState:
        with self._lock:
            return self._state

    @property
    def preflight_report(self) -> PreflightReport | None:
        return self._preflight

    @property
    def validation_report(self) -> ValidationReport | None:
        return self._last_validation

    @property
    def cutover_report(self) -> CutoverReport | None:
        return self._cutover_report

    def preflight(self, storage: StorageEstimate) -> PreflightReport:
        if self.state is not MigrationState.NEW:
            raise MigrationError("preflight has already run", self.state)
        source = self._registry.resolve(self._source_identity)
        target = self._registry.resolve(self._target_identity)
        compatibility = check_compatibility(source.schema, target.schema)
        checks = (
            StorageGate(self._limits).evaluate(storage),
            self._feature_gate(source, target),
            self._version_pair_gate(),
        )
        report = PreflightReport(
            source=source,
            target=target,
            compatibility=compatibility,
            checks=checks,
        )
        if report.ok:
            with self._lock:
                self._preflight = report
                self._state = MigrationState.PREFLIGHT_PASSED
        return report

    def _feature_gate(
        self, source: VersionSpec, target: VersionSpec
    ) -> GateReport:
        required = {
            "shadow_read": (target,),
            "dual_write": (source, target),
            "transactional_cutover": (source, target),
        }
        missing = sorted(
            feature
            for feature, specs in required.items()
            if not all(spec.supports(feature) for spec in specs)
        )
        return GateReport(
            name="version_features",
            status=GateStatus.FAIL if missing else GateStatus.PASS,
            message=(
                f"missing features: {', '.join(missing)}"
                if missing
                else "exact versions registered with all required features"
            ),
            details={
                "source": f"{source.identity.engine}/{source.identity.version}",
                "target": f"{target.identity.engine}/{target.identity.version}",
                "missing": missing,
            },
        )

    def _version_pair_gate(self) -> GateReport:
        same = self._source_identity == self._target_identity
        return GateReport(
            name="version_pair",
            status=GateStatus.FAIL if same else GateStatus.PASS,
            message=(
                "source and target identities are identical"
                if same
                else "source and target identities are distinct"
            ),
        )

    def start_shadow(self) -> None:
        with self._lock:
            if self._state is not MigrationState.PREFLIGHT_PASSED:
                raise MigrationError("valid preflight is required", self._state)
            self._shadow = ShadowTraffic(
                self._target,
                latency_observer=self.target_latency.observe,
            )
            self._state = MigrationState.SHADOWING

    def read(self, operation: Operation) -> object:
        if operation.kind != "read":
            raise ValueError("read() accepts reads only")
        with self._lock:
            state = self._state
            shadow = self._shadow
            store = self._primary
        started = time.perf_counter()
        try:
            result = store.execute(operation)
            if state is MigrationState.SHADOWING and shadow is not None:
                try:
                    shadow.observe_read(operation, result)
                except RuntimeError:
                    pass
            return result
        finally:
            self.read_latency.observe((time.perf_counter() - started) * 1000)

    def write(self, operation: Operation) -> object:
        if operation.kind != "write":
            raise ValueError("write() accepts writes only")
        with self._write_lock:
            with self._lock:
                state = self._state
                router = self._router
            if state is MigrationState.DUAL_WRITE and router is not None:
                return router.write(operation)
            if state is MigrationState.COMPLETE:
                return self._target.execute(operation)
            return self._source.execute(operation)

    def validate(self) -> ValidationReport:
        with self._lock:
            if self._state is not MigrationState.SHADOWING:
                raise MigrationError(
                    "shadow traffic must be running before validation",
                    self._state,
                )
            shadow = self._shadow
            preflight = self._preflight
        if shadow is None or preflight is None:
            raise MigrationError("shadow state is incomplete", self.state)
        drained = shadow.drain(self._validation_timeout_s)
        stats = shadow.stats()
        storage = next(
            (item for item in preflight.checks if item.name == "storage"),
            GateReport(
                name="storage",
                status=GateStatus.FAIL,
                message="storage preflight result is missing",
            ),
        )
        checks = (
            ShadowGate(self._limits).evaluate(
                compared=stats.compared,
                mismatches=stats.mismatches,
                errors=stats.errors,
                dropped=stats.dropped,
            ),
            self.read_latency.evaluate(),
            self.target_latency.evaluate(),
            storage,
        )
        if not drained:
            checks = checks + (
                GateReport(
                    name="shadow_drain",
                    status=GateStatus.FAIL,
                    message="shadow queue did not drain before the deadline",
                ),
            )
        report = ValidationReport(checks=checks, shadow=stats)
        with self._lock:
            self._last_validation = report
            if report.ok and self._state is MigrationState.SHADOWING:
                self._state = MigrationState.VALIDATED
        return report

    def start_dual_write(self, base_duration_s: float = 600.0) -> DualWriteWindowStatus:
        with self._lock:
            if self._state is not MigrationState.VALIDATED:
                raise MigrationError(
                    "validation must pass before dual-write",
                    self._state,
                )
            self._router = DualWriteRouter(self._source, self._target)
            self._window = DualWriteWindow(
                base_duration_s,
                self._limits.max_dual_write_extension_s,
                clock=self._clock,
            )
            self._window.start()
            self._state = MigrationState.DUAL_WRITE
            return self._window.status()

    def extend_dual_write(self, seconds: float) -> DualWriteWindowStatus:
        with self._lock:
            if self._state is not MigrationState.DUAL_WRITE:
                raise MigrationError(
                    "dual-write must be active before extension",
                    self._state,
                )
            if self._window is None:
                raise MigrationError("dual-write window is missing", self._state)
            return self._window.extend(seconds)

    def cutover(self) -> CutoverReport:
        started = self._clock()
        with self._write_lock:
            with self._lock:
                if self._state is not MigrationState.DUAL_WRITE:
                    raise MigrationError(
                        "dual-write must be active before cutover",
                        self._state,
                    )
                if self._router is None or self._window is None:
                    raise MigrationError("dual-write state is incomplete", self._state)
                window = self._window.status()
                if not window.active:
                    raise MigrationError(
                        "dual-write window expired before cutover",
                        self._state,
                    )
                router = self._router
                self._state = MigrationState.CUTOVER

            try:
                self._fence_source()
                remaining = self._limits.cutover_timeout_s - (
                    self._clock() - started
                )
                if remaining <= 0 or not router.drain(remaining):
                    raise MigrationError(
                        "dual-write queue did not drain before the cutover deadline",
                        MigrationState.CUTOVER,
                    )
                stats = router.stats()
                if stats.failures or stats.pending:
                    raise MigrationError(
                        f"dual-write is not clean: failures={stats.failures} "
                        f"pending={stats.pending}",
                        MigrationState.CUTOVER,
                    )
                if self._target_checkpoint is not None and not self._target_checkpoint():
                    raise MigrationError(
                        "target checkpoint is behind the source",
                        MigrationState.CUTOVER,
                    )
                if self._clock() - started >= self._limits.cutover_timeout_s:
                    raise MigrationError(
                        "cutover deadline was reached before target activation",
                        MigrationState.CUTOVER,
                    )
                self._activate_target_cb()
                elapsed_ms = (self._clock() - started) * 1000
                if elapsed_ms > self._limits.cutover_timeout_s * 1000:
                    raise MigrationError(
                        f"cutover took {elapsed_ms:.1f} ms and exceeded the deadline",
                        MigrationState.CUTOVER,
                    )
            except Exception as exc:
                self._rollback_after_failed_cutover()
                self._stop_shadow()
                router.stop(timeout=0.1)
                if isinstance(exc, MigrationError):
                    raise
                raise MigrationError(str(exc), MigrationState.ROLLED_BACK) from exc

            with self._lock:
                self._primary = self._target
                self._state = MigrationState.COMPLETE
                self._router = None
                report = CutoverReport(
                    elapsed_ms=elapsed_ms,
                    dual_write=stats,
                    switched=True,
                )
                self._cutover_report = report
            router.stop(timeout=0.1)
            self._stop_shadow()
            return report

    def _rollback_after_failed_cutover(self) -> None:
        try:
            self._deactivate_target_cb()
            self._unfence_source()
        finally:
            with self._lock:
                self._primary = self._source
                self._state = MigrationState.ROLLED_BACK

    def _stop_shadow(self) -> None:
        with self._lock:
            shadow = self._shadow
            self._shadow = None
        if shadow is not None:
            shadow.stop(timeout=0.1)

    def close(self) -> None:
        with self._lock:
            router = self._router
            self._router = None
            shadow = self._shadow
            self._shadow = None
        if shadow is not None:
            shadow.stop(timeout=1.0)
        if router is not None:
            router.stop(timeout=1.0)
