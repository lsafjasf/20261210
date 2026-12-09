"""Public result types for the async cancellation runtime."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class CancellationStatus(str, Enum):
    """Terminal or in-flight outcomes visible to a cancellation caller."""

    CONFIRMED_CANCELLED = "confirmed_cancelled"
    ALREADY_CANCELLED = "already_cancelled"
    CANCELLED_UNCONFIRMED = "cancelled_unconfirmed"
    COMPLETED = "completed"
    FAILED = "failed"
    NOT_FOUND = "not_found"


CancelStatus = CancellationStatus


class CancelledRequest(asyncio.CancelledError):
    """Raised inside a request coroutine after cancellation is accepted."""

    def __init__(self, request_id: str, reason: str = "request cancelled") -> None:
        super().__init__(reason)
        self.request_id = request_id
        self.reason = reason


CancellationError = CancelledRequest


@dataclass(frozen=True, slots=True)
class PropagationHop:
    """Acknowledgement from one downstream cancellation hop."""

    name: str
    acknowledged: bool
    latency_ms: float = 0.0
    error: str | None = None


@dataclass(frozen=True, slots=True)
class LiquidationProof:
    """Evidence that one request's occupancy was returned to the ledger."""

    holds_total: int = 0
    holds_liquidated: int = 0
    accounted_bytes: int = 0
    slots_returned: int = 0
    buffers_returned: int = 0
    ledger_zero: bool = False
    timed_out: bool = False

    @property
    def complete(self) -> bool:
        return (
            not self.timed_out
            and self.holds_liquidated == self.holds_total
            and self.ledger_zero
        )


@dataclass(frozen=True, slots=True)
class CancelReceipt:
    """Caller-visible proof describing what a cancellation actually did."""

    request_id: str
    status: CancellationStatus
    confirmed: bool
    cancel_wall_ms: float = 0.0
    propagation: tuple[PropagationHop, ...] = ()
    liquidation: LiquidationProof = field(default_factory=LiquidationProof)
    deferred: int = 0
    result: Any = None
    reason: str | None = None
    created_at: float = 0.0

    @property
    def hops(self) -> tuple[str, ...]:
        return tuple(hop.name for hop in self.propagation)

    @property
    def holds_total(self) -> int:
        return self.liquidation.holds_total

    @property
    def holds_liquidated(self) -> int:
        return self.liquidation.holds_liquidated

    @property
    def accounted_bytes(self) -> int:
        return self.liquidation.accounted_bytes

    @property
    def ledger_zero(self) -> bool:
        return self.liquidation.ledger_zero

    def as_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "status": self.status.value,
            "confirmed": self.confirmed,
            "cancel_wall_ms": self.cancel_wall_ms,
            "deferred": self.deferred,
            "hops": list(self.hops),
            "liquidation": {
                "holds_total": self.holds_total,
                "holds_liquidated": self.holds_liquidated,
                "accounted_bytes": self.accounted_bytes,
                "slots_returned": self.liquidation.slots_returned,
                "buffers_returned": self.liquidation.buffers_returned,
                "ledger_zero": self.ledger_zero,
                "timed_out": self.liquidation.timed_out,
            },
            "reason": self.reason,
        }

    def __bool__(self) -> bool:
        return self.confirmed


CancellationReceipt = CancelReceipt
