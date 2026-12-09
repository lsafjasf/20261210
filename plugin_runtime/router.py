"""Gray-release router: pins tagged traffic batches to generations."""

from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Dict, Optional

from .types import Request


@dataclass(frozen=True)
class RoutingDecision:
    generation: str
    reason: str  # "pinned-tag" | "default" | "rollback-fallback"


class GrayRouter:
    """Routes each request to exactly one generation.

    - Tagged traffic: a tag (batch) is pinned to a specific generation,
      so batch A and batch B deterministically land on different
      implementation generations.
    - Untagged traffic: falls to the stable default generation.
    - Pins are only consulted for generations still active in the
      registry; a pin to a draining/removed generation falls back to the
      default (used during rollback).
    """

    def __init__(self, registry, default_generation: str) -> None:
        self._registry = registry
        self._lock = threading.Lock()
        self._tag_pins: Dict[str, str] = {}
        self._default = default_generation

    @property
    def default_generation(self) -> str:
        return self._default

    def pin(self, tag: str, generation: str) -> None:
        with self._lock:
            self._tag_pins[tag] = generation

    def unpin(self, tag: str) -> None:
        with self._lock:
            self._tag_pins.pop(tag, None)

    def unpin_generation(self, generation: str) -> None:
        """Atomically drop every pin pointing at ``generation``."""
        with self._lock:
            doomed = [t for t, g in self._tag_pins.items() if g == generation]
            for tag in doomed:
                del self._tag_pins[tag]

    def pins(self) -> Dict[str, str]:
        with self._lock:
            return dict(self._tag_pins)

    def route(self, request: Request) -> RoutingDecision:
        tag: Optional[str] = request.traffic_tag
        if tag is not None:
            with self._lock:
                pinned = self._tag_pins.get(tag)
            if pinned is not None:
                if self._registry.is_active(pinned):
                    return RoutingDecision(pinned, "pinned-tag")
                return RoutingDecision(self._default, "rollback-fallback")
        return RoutingDecision(self._default, "default")
