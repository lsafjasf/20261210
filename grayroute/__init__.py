"""Deterministic, coupled canary routing for database and message traffic."""

from .model import Lane, RolloutSnapshot, RouteDecision, route_decision
from .router import (
    DEFAULT_MAX_CONVERGENCE_S,
    RequestPinner,
    RouteConflict,
    Router,
)
from .store import SnapshotStore

__all__ = [
    "DEFAULT_MAX_CONVERGENCE_S",
    "Lane",
    "RequestPinner",
    "RolloutSnapshot",
    "RouteConflict",
    "RouteDecision",
    "Router",
    "SnapshotStore",
    "route_decision",
]
