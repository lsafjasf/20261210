"""Generation registry: holds the parallel implementation generations."""

from __future__ import annotations

import threading
from typing import Callable, Dict, List, Optional

from .types import Request, Response

# A generation implementation: payload in, (payload, ok) out.
GenerationHandler = Callable[[Request], Response]


class UnknownGenerationError(KeyError):
    pass


class GenerationRegistry:
    """Thread-safe registry of implementation generations.

    Two generations (e.g. "gen-1" stable, "gen-2" gray) coexist during a
    parallel gray release. A generation can be in one of three states:
    active (serving), draining (no new admissions, in-flight finishing),
    or removed.
    """

    ACTIVE = "active"
    DRAINING = "draining"

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._handlers: Dict[str, GenerationHandler] = {}
        self._states: Dict[str, str] = {}

    def register(self, name: str, handler: GenerationHandler) -> None:
        with self._lock:
            self._handlers[name] = handler
            self._states[name] = self.ACTIVE

    def get(self, name: str) -> GenerationHandler:
        try:
            return self._handlers[name]
        except KeyError:
            raise UnknownGenerationError(name) from None

    def state(self, name: str) -> str:
        return self._states[name]

    def is_active(self, name: str) -> bool:
        with self._lock:
            return self._states.get(name) == self.ACTIVE

    def start_draining(self, name: str) -> None:
        with self._lock:
            if self._states.get(name) == self.ACTIVE:
                self._states[name] = self.DRAINING

    def remove(self, name: str) -> None:
        with self._lock:
            self._handlers.pop(name, None)
            self._states.pop(name, None)

    def generations(self) -> List[str]:
        with self._lock:
            return sorted(self._handlers)
