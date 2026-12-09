"""Cancellation runtime with propagation barriers and occupancy proof."""

from __future__ import annotations

import asyncio
import inspect
import itertools
import time
from dataclasses import dataclass, field, replace
from typing import Any, Callable

from .context import RequestContext
from .handle import RequestHandle
from .ledger import OccupancyLedger
from .types import (
    CancelReceipt,
    CancellationStatus,
    CancelledRequest,
    LiquidationProof,
    PropagationHop,
)


@dataclass(slots=True)
class _Hop:
    name: str
    handler: Callable[..., Any]
    takes_deadline: bool = False


@dataclass(slots=True)
class _RequestRecord:
    request_id: str
    context: RequestContext | None = None
    task: asyncio.Task[Any] | None = None
    state: str = "pending"
    result: Any = None
    error: BaseException | None = None
    receipt: CancelReceipt | None = None
    proof: LiquidationProof | None = None
    cancel_confirmation: asyncio.Future[CancelReceipt] | None = None
    cancel_started: float | None = None
    cancel_deadline: float | None = None
    cancel_reason: str | None = None
    submitted_at: float = field(default_factory=time.perf_counter)
    finished_at: float | None = None
    done_event: asyncio.Event = field(default_factory=asyncio.Event)
    cleanup_tasks: set[asyncio.Task[Any]] = field(default_factory=set)
    cleanup_pending: int = 0
    counted: bool = False


class AsyncCancellationRuntime:
    """Submit async requests and cancel them with verifiable evidence."""

    def __init__(
        self,
        *,
        confirmation_timeout: float = 5.0,
        cleanup_timeout: float = 5.0,
    ) -> None:
        if confirmation_timeout <= 0:
            raise ValueError("confirmation_timeout must be positive")
        self.ledger = OccupancyLedger()
        self.confirmation_timeout = float(confirmation_timeout)
        self.cleanup_timeout = float(cleanup_timeout)
        self._records: dict[str, _RequestRecord] = {}
        self._hops: list[_Hop] = []
        self._ids = itertools.count(1)
        self._submitted = 0
        self._completed = 0
        self._failed = 0
        self._cancelled = 0
        self.last_convergence_seconds: float | None = None

    @property
    def records(self) -> dict[str, _RequestRecord]:
        return self._records

    def register_hop(
        self, name: str, handler: Callable[..., Any]
    ) -> AsyncCancellationRuntime:
        if not callable(handler):
            raise TypeError("propagation hop must be callable")
        takes_deadline = self._takes_deadline(handler)
        self._hops.append(_Hop(name=name, handler=handler, takes_deadline=takes_deadline))
        return self

    add_hop = register_hop

    @staticmethod
    def _takes_deadline(handler: Callable[..., Any]) -> bool:
        try:
            signature = inspect.signature(handler)
        except (TypeError, ValueError):
            return False
        positional = [
            p
            for p in signature.parameters.values()
            if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)
        ]
        return len(positional) >= 2

    def submit(
        self,
        request: Callable[..., Any] | Any,
        *args: Any,
        request_id: str | None = None,
        **kwargs: Any,
    ) -> RequestHandle:
        loop = asyncio.get_running_loop()
        rid = request_id or f"req-{next(self._ids):06d}"
        if rid in self._records:
            raise ValueError(f"duplicate request id: {rid}")
        record = _RequestRecord(request_id=rid)
        record.context = RequestContext(self.ledger, record)
        self._records[rid] = record
        self._submitted += 1
        record.task = loop.create_task(
            self._execute(record, request, args, kwargs), name=f"request:{rid}"
        )
        return RequestHandle(self, record)

    start = submit

    async def _execute(
        self,
        record: _RequestRecord,
        request: Any,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> Any:
        record.state = "running"
        try:
            if callable(request):
                outcome = request(record.context, *args, **kwargs)
            else:
                outcome = request
            if inspect.isawaitable(outcome):
                outcome = await outcome
        except CancelledRequest as exc:
            record.cancel_reason = exc.reason
            if record.state != "cancelling":
                record.state = "cancelled_unconfirmed"
            raise
        except asyncio.CancelledError:
            if record.state != "cancelling":
                record.state = "cancelled_unconfirmed"
            raise
        except BaseException as exc:
            record.error = exc
            record.state = "failed"
            raise
        else:
            if record.state != "cancelling":
                record.result = outcome
                record.state = "completed"
            return outcome
        finally:
            if record.state != "cancelling":
                record.proof = self.ledger.liquidate(record.request_id)
                if record.state == "completed" and not record.counted:
                    record.counted = True
                    self._completed += 1
                elif record.state == "failed" and not record.counted:
                    record.counted = True
                    self._failed += 1
            record.finished_at = time.perf_counter()
            record.done_event.set()
            if record.state != "cancelling":
                self._schedule_cleanup(record)

    def _schedule_cleanup(
        self, record: _RequestRecord, items: list[Any] | None = None
    ) -> int:
        if items is None:
            items = record.context.take_cleanup_items()
        record.cleanup_pending = len(items)
        for item in items:
            task = asyncio.create_task(
                self._run_cleanup(record, item), name=f"cleanup:{record.request_id}"
            )
            record.cleanup_tasks.add(task)
            task.add_done_callback(
                lambda finished, rec=record: self._cleanup_done(rec, finished)
            )
        return len(items)

    @staticmethod
    async def _run_cleanup(record: _RequestRecord, item: Any) -> None:
        value = item.cleanup()
        if inspect.isawaitable(value):
            await value

    @staticmethod
    def _cleanup_done(record: _RequestRecord, task: asyncio.Task[Any]) -> None:
        record.cleanup_tasks.discard(task)
        record.cleanup_pending = max(0, record.cleanup_pending - 1)

    async def cancel(
        self,
        request_id: str,
        *,
        reason: str | None = None,
        timeout: float | None = None,
    ) -> CancelReceipt:
        """Cancel one request and return evidence once it has been settled."""

        started = time.perf_counter()
        record = self._records.get(request_id)
        if record is None:
            return CancelReceipt(
                request_id=request_id,
                status=CancellationStatus.NOT_FOUND,
                confirmed=False,
                reason="unknown request id",
                created_at=started,
            )

        if record.receipt is not None:
            previous = record.receipt
            if previous.status == CancellationStatus.CONFIRMED_CANCELLED:
                return replace(
                    previous,
                    status=CancellationStatus.ALREADY_CANCELLED,
                    cancel_wall_ms=(time.perf_counter() - started) * 1000.0,
                )
            return previous

        if record.state == "cancelling":
            future = record.cancel_confirmation
            if future is not None:
                previous = await asyncio.shield(future)
                if previous.confirmed:
                    return replace(
                        previous,
                        status=CancellationStatus.ALREADY_CANCELLED,
                        cancel_wall_ms=(time.perf_counter() - started) * 1000.0,
                    )
                return previous

        if record.state not in {"pending", "running"}:
            return self._terminal_receipt(record, started)
        if record.task is not None and record.task.done():
            return self._terminal_receipt(record, started)

        record.state = "cancelling"
        record.cancel_started = started
        record.cancel_reason = reason
        limit = self.confirmation_timeout if timeout is None else float(timeout)
        if limit <= 0:
            raise ValueError("timeout must be positive")
        record.cancel_deadline = started + limit
        record.cancel_confirmation = asyncio.get_running_loop().create_future()
        record.context._mark_cancelled(reason or "request cancelled")
        try:
            receipt = await self._confirm_cancellation(record)
        except asyncio.CancelledError:
            raise
        except BaseException as exc:
            receipt = self._failed_confirmation_receipt(record, exc, started)
        if record.cancel_confirmation is not None and not record.cancel_confirmation.done():
            record.cancel_confirmation.set_result(receipt)
        return receipt

    def _terminal_receipt(
        self, record: _RequestRecord, started: float
    ) -> CancelReceipt:
        proof = record.proof or self.ledger.liquidate(record.request_id)
        wall_ms = (time.perf_counter() - started) * 1000.0
        if record.state == "completed":
            return CancelReceipt(
                request_id=record.request_id,
                status=CancellationStatus.COMPLETED,
                confirmed=False,
                cancel_wall_ms=wall_ms,
                liquidation=proof,
                result=record.result,
                reason="request already completed",
                created_at=started,
            )
        if record.state == "failed":
            return CancelReceipt(
                request_id=record.request_id,
                status=CancellationStatus.FAILED,
                confirmed=False,
                cancel_wall_ms=wall_ms,
                liquidation=proof,
                reason=f"request failed: {record.error!r}",
                created_at=started,
            )
        return CancelReceipt(
            request_id=record.request_id,
            status=CancellationStatus.CANCELLED_UNCONFIRMED,
            confirmed=False,
            cancel_wall_ms=wall_ms,
            liquidation=proof,
            reason=record.cancel_reason or "cancellation was not confirmed",
            created_at=started,
        )

    async def _confirm_cancellation(self, record: _RequestRecord) -> CancelReceipt:
        context = record.context
        assert context is not None
        deadline = record.cancel_deadline or (
            time.perf_counter() + self.confirmation_timeout
        )
        propagation: list[PropagationHop] = []
        for hop in self._hops:
            remaining = deadline - time.perf_counter()
            hop_started = time.perf_counter()
            acknowledged = True
            error: str | None = None
            try:
                if remaining <= 0:
                    raise TimeoutError("propagation deadline exceeded")
                if hop.takes_deadline:
                    value = hop.handler(context, deadline)
                else:
                    value = hop.handler(context)
                if inspect.isawaitable(value):
                    value = await asyncio.wait_for(value, timeout=remaining)
                if value is False:
                    acknowledged = False
                    error = "hop rejected cancellation"
            except TimeoutError:
                acknowledged = False
                error = "hop acknowledgement timed out"
            except asyncio.CancelledError:
                acknowledged = False
                error = "hop acknowledgement was cancelled"
            except BaseException as exc:
                acknowledged = False
                error = f"{type(exc).__name__}: {exc}"
            propagation.append(
                PropagationHop(
                    name=hop.name,
                    acknowledged=acknowledged,
                    latency_ms=(time.perf_counter() - hop_started) * 1000.0,
                    error=error,
                )
            )

        stopped = await self._stop_task(record, deadline)
        timed_out = not stopped
        proof = self.ledger.liquidate(record.request_id, timed_out=timed_out)
        record.proof = proof
        upstream_confirmed = all(hop.acknowledged for hop in propagation)
        barrier_ok = upstream_confirmed and proof.complete and stopped
        propagation.append(
            PropagationHop(
                name="runtime.confirmation-barrier",
                acknowledged=barrier_ok,
                latency_ms=0.0,
                error=None if barrier_ok else "occupancy or task stop incomplete",
            )
        )
        confirmed = barrier_ok
        cleanup_items = context.take_cleanup_items()
        deferred = len(cleanup_items)
        now = time.perf_counter()
        receipt = CancelReceipt(
            request_id=record.request_id,
            status=(
                CancellationStatus.CONFIRMED_CANCELLED
                if confirmed
                else CancellationStatus.CANCELLED_UNCONFIRMED
            ),
            confirmed=confirmed,
            cancel_wall_ms=(now - (record.cancel_started or now)) * 1000.0,
            propagation=tuple(propagation),
            liquidation=proof,
            deferred=deferred,
            reason=record.cancel_reason,
            created_at=now,
        )
        record.receipt = receipt
        record.state = "cancelled" if confirmed else "cancelled_unconfirmed"
        record.finished_at = now
        record.done_event.set()
        if not record.counted:
            record.counted = True
            self._cancelled += 1
        self._schedule_cleanup(record, cleanup_items)
        return receipt

    @staticmethod
    async def _stop_task(record: _RequestRecord, deadline: float) -> bool:
        task = record.task
        if task is None or task.done():
            return True
        await asyncio.sleep(0)
        if task.done():
            return True
        task.cancel()
        remaining = deadline - time.perf_counter()
        if remaining <= 0:
            return task.done()
        await asyncio.wait({task}, timeout=remaining)
        return task.done()

    def _failed_confirmation_receipt(
        self,
        record: _RequestRecord,
        exc: BaseException,
        started: float,
    ) -> CancelReceipt:
        proof = self.ledger.liquidate(record.request_id, timed_out=True)
        receipt = CancelReceipt(
            request_id=record.request_id,
            status=CancellationStatus.CANCELLED_UNCONFIRMED,
            confirmed=False,
            cancel_wall_ms=(time.perf_counter() - started) * 1000.0,
            liquidation=proof,
            reason=f"confirmation failed: {type(exc).__name__}: {exc}",
            created_at=started,
        )
        record.proof = proof
        record.receipt = receipt
        record.state = "cancelled_unconfirmed"
        record.done_event.set()
        if not record.counted:
            record.counted = True
            self._cancelled += 1
        return receipt

    async def wait_for_quiescence(self, timeout: float = 5.0) -> bool:
        """Wait until every task, hold and cleanup is below baseline."""

        started = time.perf_counter()
        deadline = started + timeout
        while True:
            active = any(
                record.task is not None and not record.task.done()
                for record in self._records.values()
            )
            cleanup = any(
                record.cleanup_pending > 0 for record in self._records.values()
            )
            clean = not active and not cleanup and self.ledger.is_empty
            if clean:
                self.last_convergence_seconds = time.perf_counter() - started
                return True
            remaining = deadline - time.perf_counter()
            if remaining <= 0:
                self.last_convergence_seconds = None
                return False
            await asyncio.sleep(min(0.002, remaining))

    wait_for_idle = wait_for_quiescence
    quiesce = wait_for_quiescence

    async def cancel_all(
        self, *, reason: str | None = None, timeout: float | None = None
    ) -> list[CancelReceipt]:
        targets = [
            request_id
            for request_id, record in self._records.items()
            if record.state in {"pending", "running", "cancelling"}
        ]
        if not targets:
            return []
        return list(
            await asyncio.gather(
                *(self.cancel(rid, reason=reason, timeout=timeout) for rid in targets)
            )
        )

    def snapshot(self) -> dict[str, Any]:
        ledger = self.ledger.snapshot()
        states: dict[str, int] = {}
        for record in self._records.values():
            states[record.state] = states.get(record.state, 0) + 1
        return {
            **ledger,
            "submitted": self._submitted,
            "completed": self._completed,
            "failed": self._failed,
            "cancelled": self._cancelled,
            "active": sum(
                1
                for record in self._records.values()
                if record.task is not None and not record.task.done()
            ),
            "states": states,
            "cleanup_pending": sum(
                record.cleanup_pending for record in self._records.values()
            ),
        }

    def metrics(self) -> dict[str, Any]:
        return self.snapshot()
