"""Error taxonomy for the strict mixed-encoding decoder.

Every rejected byte sequence is mapped to exactly one *error category*.
The category space is intentionally small and mutually exclusive so that
classification results can be measured for cross-category confusion.
"""

from __future__ import annotations

from dataclasses import dataclass


class ErrorCategory:
    """Stable, mutually exclusive error category identifiers."""

    INVALID_SEQUENCE = "INVALID_SEQUENCE"
    INVALID_SURROGATE = "INVALID_SURROGATE"
    TRUNCATED_SEQUENCE = "TRUNCATED_SEQUENCE"
    REVERSED_BOM = "REVERSED_BOM"
    OUT_OF_RANGE = "OUT_OF_RANGE"
    OVERLONG_ENCODING = "OVERLONG_ENCODING"

    ALL = frozenset(
        {
            INVALID_SEQUENCE,
            INVALID_SURROGATE,
            TRUNCATED_SEQUENCE,
            REVERSED_BOM,
            OUT_OF_RANGE,
            OVERLONG_ENCODING,
        }
    )


@dataclass(frozen=True, slots=True)
class DecodeError:
    """A single classified error located in the input byte stream."""

    category: str
    offset: int
    length: int
    detail: str = ""

    def __post_init__(self) -> None:
        if self.category not in ErrorCategory.ALL:
            raise ValueError(f"unknown error category: {self.category!r}")
        if self.offset < 0 or self.length <= 0:
            raise ValueError("offset must be >= 0 and length must be > 0")


class StrictDecodeError(UnicodeDecodeError):
    """Raised by strict decoding; carries the full classified error list."""

    def __init__(self, encoding: str, errors: list[DecodeError], data: bytes) -> None:
        first = errors[0]
        super().__init__(
            encoding,
            data,
            first.offset,
            min(first.offset + first.length, len(data)),
            first.detail or first.category,
        )
        self._errors = tuple(errors)

    @property
    def errors(self) -> tuple[DecodeError, ...]:
        return self._errors

    @property
    def first_category(self) -> str:
        return self._errors[0].category
