"""UTF-32LE/BE validation with range and surrogate classification."""

from __future__ import annotations

from .errors import DecodeError, ErrorCategory

REPLACEMENT = "�"


def _read_unit(data: bytes, offset: int, little_endian: bool) -> int:
    if little_endian:
        return (
            data[offset]
            | (data[offset + 1] << 8)
            | (data[offset + 2] << 16)
            | (data[offset + 3] << 24)
        )
    return (
        (data[offset] << 24)
        | (data[offset + 1] << 16)
        | (data[offset + 2] << 8)
        | data[offset + 3]
    )


def scan(data: bytes, little_endian: bool) -> tuple[list[DecodeError], str]:
    """Validate a BOM-stripped UTF-32 payload."""
    errors: list[DecodeError] = []
    out: list[str] = []

    for offset in range(0, len(data) - 3, 4):
        code_point = _read_unit(data, offset, little_endian)
        if 0xD800 <= code_point <= 0xDFFF:
            errors.append(
                DecodeError(
                    ErrorCategory.INVALID_SURROGATE,
                    offset,
                    4,
                    "UTF-32 code unit in surrogate range",
                )
            )
            out.append(REPLACEMENT)
        elif code_point > 0x10FFFF:
            errors.append(
                DecodeError(
                    ErrorCategory.OUT_OF_RANGE,
                    offset,
                    4,
                    "code point above U+10FFFF",
                )
            )
            out.append(REPLACEMENT)
        else:
            out.append(chr(code_point))

    remainder = len(data) % 4
    if remainder:
        errors.append(
            DecodeError(
                ErrorCategory.TRUNCATED_SEQUENCE,
                len(data) - remainder,
                remainder,
                "trailing bytes do not form a complete code unit",
            )
        )

    return errors, "".join(out)
