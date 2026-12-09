"""Cross-process generation handoff for shared SQLite state."""

from .contract import (
    CompatibilityResult,
    GenerationCompatibilityError,
    check_compatibility,
    semantic_key,
)
from .store import Coordinator, HandoffCoordinator, SharedStateStore, StoreError, WriteResult

__all__ = [
    "CompatibilityResult",
    "Coordinator",
    "GenerationCompatibilityError",
    "HandoffCoordinator",
    "SharedStateStore",
    "StoreError",
    "WriteResult",
    "check_compatibility",
    "semantic_key",
]
