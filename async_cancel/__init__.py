"""Verifiable asynchronous request cancellation.

The runtime is intentionally standard-library only.  A cancellation receipt
is returned only after downstream acknowledgements and occupancy settlement
have reached a consistent state.
"""

from .context import DeferredCleanup, RequestContext
from .handle import RequestHandle
from .ledger import Hold, OccupancyLedger
from .runtime import AsyncCancellationRuntime
from .types import (
    CancelReceipt,
    CancelStatus,
    CancellationError,
    CancellationReceipt,
    CancellationStatus,
    CancelledRequest,
    LiquidationProof,
    PropagationHop,
)

CancellationRuntime = AsyncCancellationRuntime
AsyncCancelRuntime = AsyncCancellationRuntime
CancellationGate = AsyncCancellationRuntime

__all__ = [
    "AsyncCancelRuntime",
    "AsyncCancellationRuntime",
    "CancelReceipt",
    "CancelRuntime",
    "CancelStatus",
    "CancellationError",
    "CancellationGate",
    "CancellationReceipt",
    "CancellationRuntime",
    "CancellationStatus",
    "CancelledRequest",
    "DeferredCleanup",
    "Hold",
    "LiquidationProof",
    "OccupancyLedger",
    "PropagationHop",
    "RequestContext",
    "RequestHandle",
]

CancelRuntime = AsyncCancellationRuntime
