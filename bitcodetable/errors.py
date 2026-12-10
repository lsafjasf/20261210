"""Stable diagnostic codes and exceptions for code-table loading and decoding."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Iterable, Mapping


class DiagnosticCode(str, Enum):
    EMPTY_TABLE = "EMPTY_TABLE"
    INCOMPLETE_CODE_TABLE = "INCOMPLETE_CODE_TABLE"
    CODEWORD_CONFLICT = "CODEWORD_CONFLICT"
    INVALID_CODEWORD_SYNTAX = "INVALID_CODEWORD_SYNTAX"
    DUPLICATE_SYMBOL = "DUPLICATE_SYMBOL"
    TRUNCATED_CODE = "TRUNCATED_CODE"
    FRAME_HEADER_CRC_MISMATCH = "FRAME_HEADER_CRC_MISMATCH"
    PAYLOAD_CRC_MISMATCH = "PAYLOAD_CRC_MISMATCH"
    BAD_FRAME_MAGIC = "BAD_FRAME_MAGIC"
    INVALID_BITSTREAM = "INVALID_BITSTREAM"
    TRUNCATED_FRAME = "TRUNCATED_FRAME"

    def __str__(self) -> str:
        return self.value


EMPTY_TABLE = DiagnosticCode.EMPTY_TABLE.value
INCOMPLETE_CODE_TABLE = DiagnosticCode.INCOMPLETE_CODE_TABLE.value
CODEWORD_CONFLICT = DiagnosticCode.CODEWORD_CONFLICT.value
INVALID_CODEWORD_SYNTAX = DiagnosticCode.INVALID_CODEWORD_SYNTAX.value
DUPLICATE_SYMBOL = DiagnosticCode.DUPLICATE_SYMBOL.value
TRUNCATED_CODE = DiagnosticCode.TRUNCATED_CODE.value
FRAME_HEADER_CRC_MISMATCH = DiagnosticCode.FRAME_HEADER_CRC_MISMATCH.value
PAYLOAD_CRC_MISMATCH = DiagnosticCode.PAYLOAD_CRC_MISMATCH.value
BAD_FRAME_MAGIC = DiagnosticCode.BAD_FRAME_MAGIC.value
INVALID_BITSTREAM = DiagnosticCode.INVALID_BITSTREAM.value
TRUNCATED_FRAME = DiagnosticCode.TRUNCATED_FRAME.value


@dataclass(frozen=True)
class DiagnosticLocation:
    """A location that remains useful across entries, bits, and tree paths.

    ``entry`` is the zero-based table entry (or the first missing entry).
    ``bit_offset`` is the zero-based bit position in a payload or frame.
    ``path`` is an MSB-first code path (for example ``"01"``).
    ``code`` is the spelling supplied by the caller, when available.
    """

    entry: int | None = None
    bit_offset: int | None = None
    path: str | None = None
    code: str | None = None

    def as_dict(self) -> dict[str, Any]:
        result: dict[str, Any] = {}
        if self.entry is not None:
            result["entry"] = self.entry
        if self.bit_offset is not None:
            result["bit_offset"] = self.bit_offset
        if self.path is not None:
            result["path"] = self.path
        if self.code is not None:
            result["code"] = self.code
        return result

    def __eq__(self, other: object) -> bool:
        if isinstance(other, DiagnosticLocation):
            return self.as_dict() == other.as_dict()
        if isinstance(other, int) and not isinstance(other, bool):
            return self.entry == other if self.entry is not None else self.bit_offset == other
        if isinstance(other, str):
            return self.path == other
        if isinstance(other, tuple):
            values = (self.entry, self.bit_offset, self.path, self.code)
            return values == other or values[: len(other)] == other
        if isinstance(other, Mapping):
            return self.as_dict() == dict(other)
        return NotImplemented

    def __str__(self) -> str:
        if self.path is not None:
            return self.path
        if self.entry is not None:
            return str(self.entry)
        if self.bit_offset is not None:
            return str(self.bit_offset)
        return ""

    def __int__(self) -> int:
        if self.entry is not None:
            return self.entry
        if self.bit_offset is not None:
            return self.bit_offset
        return 0

    def __index__(self) -> int:
        return int(self)


@dataclass(frozen=True)
class Diagnostic:
    code: DiagnosticCode
    message: str
    stop: DiagnosticLocation
    conflict: DiagnosticLocation | None = None
    entry_index: int | None = None
    conflict_index: int | None = None
    symbol: Any = None
    details: Mapping[str, Any] = field(default_factory=dict)

    @property
    def stop_index(self) -> int | None:
        return self.stop.entry

    @property
    def bit_offset(self) -> int | None:
        return self.stop.bit_offset

    @property
    def path(self) -> str | None:
        return self.stop.path

    def as_dict(self) -> dict[str, Any]:
        result: dict[str, Any] = {
            "code": self.code.value,
            "message": self.message,
            "stop": {k: v for k, v in self.stop.as_dict().items()},
            "conflict": (
                {k: v for k, v in self.conflict.as_dict().items()}
                if self.conflict is not None
                else None
            ),
            "entry_index": self.entry_index,
            "conflict_index": self.conflict_index,
        }
        if self.symbol is not None:
            result["symbol"] = self.symbol
        if self.details:
            result["details"] = dict(self.details)
        return result


class DiagnosticError(Exception):
    """Base exception carrying a stable machine-readable diagnostic."""

    def __init__(
        self,
        code: DiagnosticCode | str,
        message: str,
        *,
        stop: DiagnosticLocation | int | str | None = None,
        conflict: DiagnosticLocation | int | str | None = None,
        entry_index: int | None = None,
        conflict_index: int | None = None,
        symbol: Any = None,
        details: Mapping[str, Any] | None = None,
    ) -> None:
        if not isinstance(code, DiagnosticCode):
            code = DiagnosticCode(code)
        if isinstance(stop, DiagnosticLocation):
            stop_location = stop
        elif isinstance(stop, int) and not isinstance(stop, bool):
            stop_location = DiagnosticLocation(entry=stop)
        elif isinstance(stop, str):
            stop_location = DiagnosticLocation(path=stop)
        else:
            stop_location = DiagnosticLocation()
        if isinstance(conflict, DiagnosticLocation):
            conflict_location = conflict
        elif isinstance(conflict, int) and not isinstance(conflict, bool):
            conflict_location = DiagnosticLocation(entry=conflict)
        elif isinstance(conflict, str):
            conflict_location = DiagnosticLocation(path=conflict)
        else:
            conflict_location = None
        if entry_index is None:
            entry_index = stop_location.entry
        if conflict_index is None and conflict_location is not None:
            conflict_index = conflict_location.entry
        self.diagnostic = Diagnostic(
            code=code,
            message=message,
            stop=stop_location,
            conflict=conflict_location,
            entry_index=entry_index,
            conflict_index=conflict_index,
            symbol=symbol,
            details=dict(details or {}),
        )
        super().__init__(message)

    @property
    def code(self) -> DiagnosticCode:
        return self.diagnostic.code

    @property
    def stop(self) -> DiagnosticLocation:
        return self.diagnostic.stop

    @property
    def conflict(self) -> DiagnosticLocation | None:
        return self.diagnostic.conflict

    @property
    def stop_index(self) -> int | None:
        return self.diagnostic.stop_index

    @property
    def conflict_index(self) -> int | None:
        return self.diagnostic.conflict_index

    @property
    def entry_index(self) -> int | None:
        return self.diagnostic.entry_index

    @property
    def bit_offset(self) -> int | None:
        return self.diagnostic.bit_offset

    @property
    def byte_offset(self) -> int | None:
        return None if self.bit_offset is None else self.bit_offset // 8

    @property
    def path(self) -> str | None:
        return self.diagnostic.path

    @property
    def position(self) -> DiagnosticLocation:
        return self.stop

    @property
    def offset(self) -> int:
        return int(self.stop)

    @property
    def stop_offset(self) -> int:
        return int(self.stop)

    @property
    def stop_path(self) -> str | None:
        return self.stop.path

    @property
    def conflict_path(self) -> str | None:
        return None if self.conflict is None else self.conflict.path

    @property
    def conflict_offset(self) -> int | None:
        return None if self.conflict is None else int(self.conflict)

    @property
    def conflict_entry(self) -> int | None:
        return None if self.conflict is None else self.conflict.entry

    @property
    def details(self) -> Mapping[str, Any]:
        return self.diagnostic.details

    def as_dict(self) -> dict[str, Any]:
        return self.diagnostic.as_dict()

class CodeTableError(DiagnosticError, ValueError):
    """A code-table load failed; diagnostics identify the stop and conflict."""


class BitstreamError(DiagnosticError, ValueError):
    """A frame or payload could not be decoded safely."""


@dataclass
class TableReport:
    """Result of a non-raising diagnostic code-table inspection."""

    entries: int
    errors: list[Diagnostic] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.errors

    @property
    def error(self) -> Diagnostic | None:
        return self.errors[0] if self.errors else None

    @property
    def code(self) -> DiagnosticCode | None:
        error = self.error
        return None if error is None else error.code

    @property
    def stop(self) -> DiagnosticLocation | None:
        error = self.error
        return None if error is None else error.stop

    @property
    def conflict(self) -> DiagnosticLocation | None:
        error = self.error
        return None if error is None else error.conflict

    @property
    def error_code(self) -> str | None:
        error = self.error
        return None if error is None else error.code.value

    @property
    def stop_offset(self) -> int | None:
        error = self.error
        return None if error is None else int(error.stop)

    @property
    def conflict_offset(self) -> int | None:
        error = self.error
        return None if error is None or error.conflict is None else int(error.conflict)

    def summary(self) -> str:
        if self.error is None:
            return f"ok ({self.entries} entries)"
        return (
            f"{self.error.code} at {self.error.stop}; "
            f"conflict={self.error.conflict}"
        )

    def as_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "entries": self.entries,
            "errors": [error.as_dict() for error in self.errors],
        }


__all__ = [
    "DiagnosticCode",
    "DiagnosticLocation",
    "Diagnostic",
    "DiagnosticError",
    "CodeTableError",
    "BitstreamError",
    "TableReport",
    "EMPTY_TABLE",
    "INCOMPLETE_CODE_TABLE",
    "CODEWORD_CONFLICT",
    "INVALID_CODEWORD_SYNTAX",
    "DUPLICATE_SYMBOL",
    "TRUNCATED_CODE",
    "FRAME_HEADER_CRC_MISMATCH",
    "PAYLOAD_CRC_MISMATCH",
    "BAD_FRAME_MAGIC",
    "INVALID_BITSTREAM",
    "TRUNCATED_FRAME",
]
