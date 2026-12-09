"""Selectable strict decoding for mixed-encoding text."""

from __future__ import annotations

from .decoder import DecodedResult, decode, validate
from .errors import DecodeError, ErrorCategory, StrictDecodeError

__all__ = [
    "DecodedResult",
    "DecodeError",
    "ErrorCategory",
    "StrictDecodeError",
    "decode",
    "is_valid",
    "validate",
]

__version__ = "1.0.0"


def is_valid(data: bytes, encoding: str | None = None) -> bool:
    """Return ``True`` only when the payload has zero classified errors."""
    return validate(data, encoding).valid
