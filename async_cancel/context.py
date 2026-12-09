"""Per-request cancellation and occupancy context."""

from __future__ import annotations

import asyncio
import inspect
import threading
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Awaitable, Callable

from .ledger import Hold
from .types import CancelledRequest

if TYPE_CHECKING:
    from .ledger import OccupancyLedger
    from .runtime import _RequestRecord


@dataclass(frozen=True, slots=True)
class DeferredCleanup:
    label: str | None
    priority: int
    cleanup: Callable[[], Awaitable[Any] | Any]


class RequestContext:
    """Operations exposed to a request coroutine."""

    def __init__(self, ledger: OccupancyLedger, record: _RequestRecord) -> None:
        self._ledger = ledger
        self._record = record
        self._cancel_event = asyncio.Event()
        self._lock = threading.Lock()
        self._holds: list[Hold] = []
        self._cleanup_items: list[DeferredCleanup] = []

    @property
    def request_id(self) -> str:
        return self._record.request_id

    @property
    def cancel_event(self) -> asyncio.Event:
        return self._cancel_event

    @property
    def cancel_requested(self) -> bool:
        return self._cancel_event.is_set()

    @property
    def cancelled(self) -> bool:
        return self.cancel_requested

    @property
    def invocation_deadline(self) -> float | None:
        return self._record.cancel_deadline

    def check_cancelled(self) -> None:
        if self.cancel_requested:
            raise CancelledRequest(self.request_id)

    def hold(
        self,
        *,
        kind: str = "buffer",
        size: int = 0,
        label: str | None = None,
    ) -> Hold:
        self.check_cancelled()
        hold = self._ledger.acquire(
            self.request_id, kind=kind, size=size, label=label
        )
        with self._lock:
            self._holds.append(hold)
        return hold

    reserve = hold

    def release(self, hold: Hold | int) -> bool:
        released = self._ledger.release(hold)
        if released:
            with self._lock:
                target = hold.hold_id if isinstance(hold, Hold) else int(hold)
                self._holds = [
                    h for h in self._holds if h.hold_id != target
                ]
        return released

    def outstanding_holds(self) -> int:
        with self._lock:
            return len(self._holds)

    def defer_cleanup(
        self,
        cleanup: Callable[[], Awaitable[Any] | Any],
        *,
        label: str | None = None,
        priority: int = 0,
        low_priority: bool = True,
    ) -> None:
        if not callable(cleanup):
            raise TypeError("deferred cleanup must be a callable")
        item = DeferredCleanup(
            label=label,
            priority=priority if not low_priority else min(priority, 0),
            cleanup=cleanup,
        )
        with self._lock:
            self._cleanup_items.append(item)

    def take_cleanup_items(self) -> list[DeferredCleanup]:
        with self._lock:
            items = list(self._cleanup_items)
            self._cleanup_items.clear()
            return sorted(items, key=lambda item: item.priority, reverse=True)

    async def sleep(self, delay: float) -> None:
        if self.cancel_requested:
            raise CancelledRequest(self.request_id)
        if delay <= 0:
            await asyncio.sleep(0)
            self.check_cancelled()
            return
        try:
            await asyncio.wait_for(self._cancel_event.wait(), timeout=delay)
        except TimeoutError:
            return
        raise CancelledRequest(self.request_id)

    async def wait_event(
        self, event: asyncio.Event, timeout: float | None = None
    ) -> bool:
        if event.is_set():
            return True
        self.check_cancelled()
        cancel_waiter = asyncio.create_task(self._cancel_event.wait())
        target_waiter = asyncio.create_task(event.wait())
        try:
            done, pending = await asyncio.wait(
                {cancel_waiter, target_waiter},
                timeout=timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
            for waiter in pending:
                waiter.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            if target_waiter.done() and not target_waiter.cancelled():
                return True
            if cancel_waiter.done() and not cancel_waiter.cancelled():
                raise CancelledRequest(self.request_id)
            if not done:
                raise TimeoutError("event wait timed out")
            return False
        finally:
            for waiter in (cancel_waiter, target_waiter):
                if not waiter.done():
                    waiter.cancel()

    wait_for = wait_event

    def _raise_if_cancelled(self) -> None:
        self.check_cancelled()

    def _mark_cancelled(self, reason: str = "request cancelled") -> None:
        self._record.cancel_reason = reason
        self._cancel_event.set()

    @staticmethod
    def _is_awaitable(value: Any) -> bool:
        return inspect.isawaitable(value)
