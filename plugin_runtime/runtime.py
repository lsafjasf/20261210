"""PluginRuntime: admission, single-generation execution, monitoring."""

from __future__ import annotations

import threading
from typing import Optional

from .monitor import ErrorRateMonitor
from .registry import GenerationRegistry
from .rollback import InFlightTracker, RollbackController, RollbackResult
from .router import GrayRouter
from .types import Request, RequestContext, Response


class PluginRuntime:
    """Dual-generation plugin runtime with parallel gray release.

    Guarantees:
    - Every request is bound to exactly one generation for its whole
      lifecycle; the response is stamped and verified against that
      binding (fail-closed on violation, zero cross-generation mixing).
    - Per-generation error rate is monitored; breaching the threshold
      triggers an automatic rollback bounded by a 3-second deadline.
    """

    def __init__(
        self,
        registry: GenerationRegistry,
        router: GrayRouter,
        monitor: Optional[ErrorRateMonitor] = None,
        rollback: Optional[RollbackController] = None,
    ) -> None:
        self.registry = registry
        self.router = router
        self.inflight = InFlightTracker()
        self.monitor = monitor or ErrorRateMonitor()
        self.rollback_controller = rollback or RollbackController(
            registry, router, self.inflight
        )
        self.last_rollback: Optional[RollbackResult] = None
        self.rollback_done = threading.Event()

    def schedule_rollback(self, generation: str, rate: float) -> None:
        """Dispatch a monitor-triggered rollback off the request path.

        Rollback can block for up to the drain deadline, so it must not
        run on the thread serving the request that tripped the monitor.
        """
        threading.Thread(
            target=self.on_error_breach,
            args=(generation, rate),
            name=f"rollback-{generation}",
            daemon=True,
        ).start()

    def execute(self, request: Request) -> Response:
        ctx = RequestContext(request)
        decision = self.router.route(request)
        ctx.bind(decision.generation)
        handler = self.registry.get(decision.generation)
        self.inflight.admit(decision.generation)
        try:
            response = handler(request)
            # Fail-closed: a response claiming a different generation is
            # contamination and must not reach the caller.
            ctx.assert_response_generation(response.generation)
            self.monitor.record(decision.generation, response.ok)
            return response
        finally:
            self.inflight.finish(decision.generation)

    def on_error_breach(self, generation: str, rate: float) -> RollbackResult:
        """Automatic rollback entry point wired to the monitor."""
        result = self.rollback_controller.rollback(generation)
        self.last_rollback = result
        self.rollback_done.set()
        return result
