"""Stable error types for budgeted run-length streams.

The wire format is intentionally small and explicit.  Every rejection carries
an machine-readable ``code`` and, when known, the byte offset where the
problem was detected.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


class RleBudgetError(Exception):
    """Base class for all deterministic RLE budget/format failures."""

    code = "RLE_ERROR"

    def __init__(self, message: str, *, offset: int | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.offset = offset

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code,
            "message": self.message,
            "offset": self.offset,
        }


class MalformedRleError(RleBudgetError):
    """The bytes do not follow the strict RLE grammar."""

    code = "RLE_MALFORMED"


class TruncatedRleError(MalformedRleError):
    """A record or the terminal marker is incomplete."""

    code = "RLE_TRUNCATED"


@dataclass(frozen=True)
class BudgetViolation:
    """Structured description of one budget boundary crossing."""

    reason: str
    actual: int | float
    limit: int | float
    offset: int | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "reason": self.reason,
            "actual": self.actual,
            "limit": self.limit,
            "offset": self.offset,
        }


class BudgetExceededError(RleBudgetError):
    """A syntactically parseable stream crosses a caller budget."""

    def __init__(
        self,
        violation: BudgetViolation,
        *,
        extra: dict[str, int] | None = None,
    ) -> None:
        self.violation = violation
        self.reason = violation.reason
        self.actual = violation.actual
        self.limit = violation.limit
        details = f"{violation.reason}: actual={violation.actual} limit={violation.limit}"
        if violation.offset is not None:
            details += f" offset={violation.offset}"
        super().__init__(details, offset=violation.offset)
        self.code = f"BUDGET_{violation.reason.upper()}_EXCEEDED"
        self.extra = dict(extra or {})

    def to_dict(self) -> dict[str, Any]:
        result = super().to_dict()
        result["violation"] = self.violation.to_dict()
        result.update(self.extra)
        return result
