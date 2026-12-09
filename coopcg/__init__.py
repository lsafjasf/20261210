"""Cooperative consumer-group reference implementation (stdlib only).

The package simulates a broker-backed consumer group that performs
cooperative (incremental) rebalancing so that only the partitions changing
owner are revoked while every unaffected partition keeps consuming.
"""

from .broker import Broker, FencedError
from .coordinator import GroupCoordinator, HeartbeatResponse, JoinResponse
from .consumer import Consumer
from .metrics import Metrics

__all__ = [
    "Broker",
    "FencedError",
    "GroupCoordinator",
    "HeartbeatResponse",
    "JoinResponse",
    "Consumer",
    "Metrics",
]
