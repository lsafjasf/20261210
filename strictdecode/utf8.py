"""Byte-level UTF-8 validator with exact error classification.

The scanner is only invoked for rejected inputs (or explicit validation),
so the common valid-input path stays on the interpreter's C decoder.
"""

from __future__ import annotations

from .errors import DecodeError, ErrorCategory

REPLACEMENT = "�"


def _lead_length(byte: int) -> tuple[int, int]:
    """Return (sequence_length, minimum_code_point) for a lead byte."""
    if byte & 0xE0 == 0xC0:
        return 2, 0x80
    if byte & 0xF0 == 0xE0:
        return 3, 0x800
    if byte & 0xF8 == 0xF0:
        return 4, 0x10000
    return 0, 0


def scan(data: bytes) -> tuple[list[DecodeError], str]:
    """Validate UTF-8 and return (errors, replacement-decoded text)."""
    errors: list[DecodeError] = []
    out: list[str] = []
    length = len(data)
    index = 0

    while index < length:
        byte = data[index]
        if byte < 0x80:
            out.append(chr(byte))
            index += 1
            continue

        if 0x80 <= byte <= 0xBF:
            errors.append(
                DecodeError(
                    ErrorCategory.INVALID_SEQUENCE,
                    index,
                    1,
                    "continuation byte without lead byte",
                )
            )
            out.append(REPLACEMENT)
            index += 1
            continue

        if 0xF5 <= byte <= 0xF7:
            errors.append(
                DecodeError(
                    ErrorCategory.OUT_OF_RANGE,
                    index,
                    1,
                    "lead byte cannot encode a Unicode code point",
                )
            )
            out.append(REPLACEMENT)
            index += 1
            continue

        if byte >= 0xF8:
            errors.append(
                DecodeError(
                    ErrorCategory.INVALID_SEQUENCE,
                    index,
                    1,
                    "lead byte outside legal UTF-8 range",
                )
            )
            out.append(REPLACEMENT)
            index += 1
            continue

        if byte in (0xC0, 0xC1):
            errors.append(
                DecodeError(
                    ErrorCategory.OVERLONG_ENCODING,
                    index,
                    1,
                    "overlong two-byte lead",
                )
            )
            out.append(REPLACEMENT)
            index += 1
            continue

        seq_length, minimum = _lead_length(byte)
        end = index + seq_length
        first_bad = index + 1
        while first_bad < end and first_bad < length and data[first_bad] & 0xC0 == 0x80:
            first_bad += 1

        if first_bad < end:
            consumed = first_bad - index
            category = (
                ErrorCategory.TRUNCATED_SEQUENCE
                if first_bad >= length
                else ErrorCategory.INVALID_SEQUENCE
            )
            detail = (
                "truncated multi-byte sequence"
                if first_bad >= length
                else "expected continuation byte"
            )
            errors.append(DecodeError(category, index, consumed, detail))
            out.append(REPLACEMENT)
            index = first_bad
            continue

        code_point = byte & (0x7F >> seq_length)
        for cursor in range(index + 1, end):
            code_point = (code_point << 6) | (data[cursor] & 0x3F)

        if code_point < minimum:
            category = ErrorCategory.OVERLONG_ENCODING
            detail = "overlong encoding"
        elif 0xD800 <= code_point <= 0xDFFF:
            category = ErrorCategory.INVALID_SURROGATE
            detail = "UTF-8 encoding of UTF-16 surrogate"
        elif code_point > 0x10FFFF:
            category = ErrorCategory.OUT_OF_RANGE
            detail = "code point above U+10FFFF"
        else:
            out.append(chr(code_point))
            index = end
            continue

        errors.append(DecodeError(category, index, seq_length, detail))
        out.append(REPLACEMENT)
        index = end

    return errors, "".join(out)
