"""Mixed-encoding decoder with an opt-in strict mode.

Valid payloads stay on the interpreter's built-in C decoders for speed.
Classification scanners are only consulted on the rejection path or when
the caller explicitly asks for validation.
"""

from __future__ import annotations

from . import bom, utf16, utf32, utf8
from .errors import DecodeError, ErrorCategory, StrictDecodeError


class DecodedResult:
    """Outcome of a decode call; hand-written slots keep construction cheap."""

    __slots__ = ("text", "encoding", "bom_removed", "strict", "errors")

    def __init__(
        self,
        text: str,
        encoding: str,
        bom_removed: bool,
        strict: bool,
        errors: tuple[DecodeError, ...] = (),
    ) -> None:
        self.text = text
        self.encoding = encoding
        self.bom_removed = bom_removed
        self.strict = strict
        self.errors = errors

    def __repr__(self) -> str:
        return (
            "DecodedResult("
            f"encoding={self.encoding!r}, valid={self.valid}, "
            f"bom_removed={self.bom_removed}, strict={self.strict}, "
            f"errors={len(self.errors)})"
        )

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, DecodedResult):
            return NotImplemented
        return (
            self.text == other.text
            and self.encoding == other.encoding
            and self.bom_removed == other.bom_removed
            and self.strict == other.strict
            and self.errors == other.errors
        )

    @property
    def valid(self) -> bool:
        return not self.errors


def _python_name(encoding: str) -> str:
    if encoding == bom.UTF16:
        return "utf-16"
    if encoding == bom.UTF32:
        return "utf-32"
    return encoding


def _resolve_encoding(
    data: bytes, encoding: str | None
) -> tuple[str, int, bool, DecodeError | None]:
    """Resolve encoding and BOM; return (encoding, payload_offset, bom_removed, error)."""
    detected, bom_length = bom.detect_bom(data)

    if encoding is None:
        if detected is not None:
            return detected, bom_length, True, None
        return bom.UTF8, 0, False, None

    if encoding in (bom.UTF16, bom.UTF32):
        if detected is not None:
            return detected, bom_length, True, None
        default = bom.UTF16LE if encoding == bom.UTF16 else bom.UTF32LE
        return default, 0, False, None

    if encoding == detected:
        # Same byte order: the mark is a genuine BOM and is stripped.
        return encoding, bom_length, True, None

    reversed_error = bom.reversed_bom_error(data, encoding)
    if reversed_error is not None:
        return encoding, 0, False, reversed_error
    return encoding, 0, False, None


def _classify(payload: bytes, encoding: str) -> tuple[list[DecodeError], str]:
    if encoding == bom.UTF8:
        return utf8.scan(payload)
    if encoding in (bom.UTF16LE, bom.UTF16BE):
        return utf16.scan(payload, little_endian=(encoding == bom.UTF16LE))
    if encoding in (bom.UTF32LE, bom.UTF32BE):
        return utf32.scan(payload, little_endian=(encoding == bom.UTF32LE))
    raise ValueError(f"unsupported encoding: {encoding!r}")


def _lenient_builtin(payload: bytes, encoding: str) -> str:
    return payload.decode(_python_name(encoding), errors="replace")


def _fast_try(payload: bytes, encoding: str) -> str | None:
    """Strict C decode on the default fast path.

    Built-in decoders default to strict error handling and reject both
    malformed bytes and surrogate code points. Passing ``errors="strict"``
    explicitly routes through the slower error-handler wrapper, so the
    default (omitted) form is used deliberately.
    """
    try:
        return payload.decode(_python_name(encoding))
    except UnicodeDecodeError:
        return None


# First bytes that can ever begin a BOM (EF, FF, FE, 00).
_BOM_LEAD_BYTES = frozenset((0xEF, 0xFF, 0xFE, 0x00))


def _bom_free_fast_decode(
    data: bytes, canonical: str, strict: bool
) -> DecodedResult | None:
    """Single-decode path for explicit encodings with no leading BOM."""
    if not data or data[0] not in _BOM_LEAD_BYTES:
        text = _fast_try(data, canonical)
        if text is not None:
            return DecodedResult(text, canonical, False, strict)
    return None


def validate(data: bytes, encoding: str | None = None) -> DecodedResult:
    """Classify every error without raising; always returns a result."""
    canonical = bom.normalize_encoding(encoding)
    if encoding is not None and canonical is None:
        raise LookupError(f"unknown encoding: {encoding!r}")

    if canonical in (
        bom.UTF8,
        bom.UTF16LE,
        bom.UTF16BE,
        bom.UTF32LE,
        bom.UTF32BE,
    ):
        fast = _bom_free_fast_decode(data, canonical, False)
        if fast is not None:
            return fast

    resolved, offset, bom_removed, bom_error = _resolve_encoding(data, canonical)
    payload = data[offset:]

    if bom_error is None:
        text = _fast_try(payload, resolved)
        if text is not None:
            return DecodedResult(text, resolved, bom_removed, False)

    errors, replacement_text = _classify(payload, resolved)

    if bom_error is not None:
        errors = [bom_error, *errors]
        replacement_text = utf8.REPLACEMENT + replacement_text

    return DecodedResult(
        text=replacement_text,
        encoding=resolved,
        bom_removed=bom_removed,
        strict=False,
        errors=tuple(errors),
    )


def decode(
    data: bytes,
    encoding: str | None = None,
    strict: bool = False,
) -> DecodedResult:
    """Decode mixed-encoding bytes.

    With ``strict=False`` every byte stream yields text; illegal sequences
    become U+FFFD and errors are recorded on the result. With ``strict=True``
    the first classified problem raises :class:`StrictDecodeError`.
    """
    canonical = bom.normalize_encoding(encoding)
    if encoding is not None and canonical is None:
        raise LookupError(f"unknown encoding: {encoding!r}")

    if canonical in (
        bom.UTF8,
        bom.UTF16LE,
        bom.UTF16BE,
        bom.UTF32LE,
        bom.UTF32BE,
    ):
        fast = _bom_free_fast_decode(data, canonical, strict)
        if fast is not None:
            return fast

    resolved, offset, bom_removed, bom_error = _resolve_encoding(data, canonical)
    payload = data[offset:]

    if bom_error is None:
        text = _fast_try(payload, resolved)
        if text is not None:
            return DecodedResult(text, resolved, bom_removed, strict)

    errors, replacement_text = _classify(payload, resolved)
    if bom_error is not None:
        errors = [bom_error, *errors]

    if strict and errors:
        raise StrictDecodeError(_python_name(resolved), errors, data)

    if bom_error is not None:
        replacement_text = utf8.REPLACEMENT + replacement_text
    elif not strict:
        replacement_text = _lenient_builtin(payload, resolved)

    return DecodedResult(
        replacement_text,
        resolved,
        bom_removed,
        strict,
        tuple(errors),
    )
