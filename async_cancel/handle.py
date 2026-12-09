"""Awaitable handle returned for every submitted request."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .runtime import AsyncCancellationRuntime, _RequestRecord
    from .types import CancelReceipt


class RequestHandle:
    """A stable request identity plus its awaitable task and cancel method."""

    def __init__(self, runtime: AsyncCancellationRuntime, record: _RequestRecord) -> None:
        self._runtime = runtime
        self._record = record

    @property
    def request_id(self) -> str:
        return self._record.request_id

    @property
    def context(self):
        return self._record.context

    @property
    def task(self):
        return self._record.task

    @property
    def done(self) -> bool:
        return self._record.task.done() if self._record.task is not None else False

    @property
    def cancelled(self) -> bool:
        return self._record.state in {
            "cancelling",
            "cancelled",
            "cancelled_unconfirmed",
        }

    @property
    def status(self) -> str:
        return self._record.state

    @property
    def result(self) -> Any:
        return self._record.result

    @property
    def exception(self) -> BaseException | None:
        return self._record.error

    @property
    def receipt(self) -> CancelReceipt | None:
        return self._record.receipt

    @property
    def outstanding_holds(self) -> int:
        return self._runtime.ledger.outstanding(self.request_id)

    async def cancel(self, *, reason: str | None = None) -> CancelReceipt:
        return await self._runtime.cancel(self.request_id, reason=reason)

    async def wait(self) -> Any:
        return await self

    def __await__(self):
        if self._record.task is None:
            raise RuntimeError("request has not started")
        return self._record.task.__await__()

    def __repr__(self) -> str:
        return (
            f"RequestHandle(request_id={self.request_id!r}, "
            f"status={self.status!r}, done={self.done})"
        )
