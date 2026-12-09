"""Core data types for the dual-generation plugin runtime."""

from __future__ import annotations

import itertools
import threading
from dataclasses import dataclass, field
from typing import Any, Optional


_request_ids = itertools.count(1)


@dataclass(frozen=True)
class Request:
    """An inbound plugin invocation.

    ``traffic_tag`` marks the gray-release batch the caller belongs to
    (e.g. "batch-a", "batch-b"). ``None`` means untagged baseline traffic.
    """

    payload: Any
    traffic_tag: Optional[str] = None
    request_id: int = field(default_factory=lambda: next(_request_ids))


@dataclass(frozen=True)
class Response:
    """A plugin response. ``generation`` records the single generation
    that produced this response; it is stamped by the runtime, never by
    the plugin implementation itself."""

    payload: Any
    ok: bool
    generation: str
    request_id: int


class CrossGenerationError(RuntimeError):
    """Raised when a response would mix results across generations."""


class RequestContext:
    """Per-request binding to exactly one generation.

    The binding is established once, at admission time, and can never be
    rebound. This is the runtime-level guarantee that a single response
    originates from a single generation.
    """

    def __init__(self, request: Request) -> None:
        self.request = request
        self._lock = threading.Lock()
        self._bound_generation: Optional[str] = None

    def bind(self, generation: str) -> None:
        with self._lock:
            if self._bound_generation is not None:
                raise CrossGenerationError(
                    f"request {self.request.request_id} already bound to "
                    f"{self._bound_generation!r}; cannot rebind to {generation!r}"
                )
            self._bound_generation = generation

    @property
    def generation(self) -> Optional[str]:
        return self._bound_generation

    def assert_response_generation(self, generation: str) -> None:
        bound = self._bound_generation
        if bound is None or bound != generation:
            raise CrossGenerationError(
                f"request {self.request.request_id} bound to {bound!r} but "
                f"response claims {generation!r}"
            )
