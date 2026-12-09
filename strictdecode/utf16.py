"""UTF-16LE/BE validation with surrogate-aware classification."""

from __future__ import annotations

from .errors import DecodeError, ErrorCategory

REPLACEMENT = "�"


def _read_unit(data: bytes, offset: int, little_endian: bool) -> int:
    low = data[offset]
    high = data[offset + 1]
    return low | (high << 8) if little_endian else (low << 8) | high


def scan(data: bytes, little_endian: bool) -> tuple[list[DecodeError], str]:
    """Validate a BOM-stripped UTF-16 payload."""
    errors: list[DecodeError] = []
    out: list[str] = []
    units: list[int] = []

    for offset in range(0, len(data) - 1, 2):
        units.append(_read_unit(data, offset, little_endian))

    if len(data) % 2:
        errors.append(
            DecodeError(
                ErrorCategory.TRUNCATED_SEQUENCE,
                len(data) - 1,
                1,
                "trailing byte without a complete code unit",
            )
        )

    index = 0
    total = len(units)
    while index < total:
        unit = units[index]

        if 0xD800 <= unit <= 0xDBFF:
            if index + 1 < total and 0xDC00 <= units[index + 1] <= 0xDFFF:
                code_point = 0x10000 + ((unit - 0xD800) << 10) + (
                    units[index + 1] - 0xDC00
                )
                out.append(chr(code_point))
                index += 2
                continue
            errors.append(
                DecodeError(
                    ErrorCategory.INVALID_SURROGATE,
                    index * 2,
                    2,
                    "unpaired high surrogate",
                )
            )
            out.append(REPLACEMENT)
            index += 1
            continue

        if 0xDC00 <= unit <= 0xDFFF:
            errors.append(
                DecodeError(
                    ErrorCategory.INVALID_SURROGATE,
                    index * 2,
                    2,
                    "low surrogate without preceding high surrogate",
                )
            )
            out.append(REPLACEMENT)
            index += 1
            continue

        out.append(chr(unit))
        index += 1

    return errors, "".join(out)
