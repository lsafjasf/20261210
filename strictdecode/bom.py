"""Byte order mark detection and reversed-BOM classification."""

from __future__ import annotations

from .errors import DecodeError, ErrorCategory

UTF8 = "utf-8"
UTF16 = "utf-16"
UTF16LE = "utf-16-le"
UTF16BE = "utf-16-be"
UTF32 = "utf-32"
UTF32LE = "utf-32-le"
UTF32BE = "utf-32-be"

BOM_UTF8 = b"\xef\xbb\xbf"
BOM_UTF16LE = b"\xff\xfe"
BOM_UTF16BE = b"\xfe\xff"
BOM_UTF32LE = b"\xff\xfe\x00\x00"
BOM_UTF32BE = b"\x00\x00\xfe\xff"

# A valid BOM with its byte order swapped at the code-unit level.
REVERSED_UTF8_BOM = b"\xbf\xbb\xef"

_ALIASES = {
    "utf8": UTF8,
    "utf-8": UTF8,
    "u8": UTF8,
    "utf16": UTF16,
    "utf-16": UTF16,
    "u16": UTF16,
    "utf16le": UTF16LE,
    "utf-16-le": UTF16LE,
    "utf16be": UTF16BE,
    "utf-16-be": UTF16BE,
    "utf32": UTF32,
    "utf-32": UTF32,
    "u32": UTF32,
    "utf32le": UTF32LE,
    "utf-32-le": UTF32LE,
    "utf32be": UTF32BE,
    "utf-32-be": UTF32BE,
}

_NORMALIZE_CACHE: dict[str, str | None] = {}


def normalize_encoding(encoding: str | None) -> str | None:
    """Map user-supplied encoding names to canonical identifiers."""
    if encoding is None:
        return None
    cached = _NORMALIZE_CACHE.get(encoding)
    if cached is not None:
        return cached
    key = encoding.strip().lower().replace("_", "-")
    result = _ALIASES.get(key, _ALIASES.get(key.replace("-", "")))
    if len(_NORMALIZE_CACHE) < 128:
        _NORMALIZE_CACHE[encoding] = result
    return result


def detect_bom(data: bytes) -> tuple[str | None, int]:
    """Return ``(canonical_encoding, bom_length)`` for a leading BOM.

    ``(None, 0)`` means no BOM was found. Four-byte UTF-32 marks are
    tested before the overlapping two-byte UTF-16 marks so that
    ``FF FE 00 00`` is unambiguously decoded as UTF-32LE.
    """
    if data.startswith(BOM_UTF32LE):
        return UTF32LE, 4
    if data.startswith(BOM_UTF32BE):
        return UTF32BE, 4
    if data.startswith(BOM_UTF8):
        return UTF8, 3
    if data.startswith(BOM_UTF16LE):
        return UTF16LE, 2
    if data.startswith(BOM_UTF16BE):
        return UTF16BE, 2
    return None, 0


def reversed_bom_error(data: bytes, encoding: str) -> DecodeError | None:
    """Classify a leading reversed BOM for an explicitly selected encoding."""
    if encoding == UTF8 and data.startswith(REVERSED_UTF8_BOM):
        return DecodeError(
            ErrorCategory.REVERSED_BOM,
            0,
            3,
            "reversed UTF-8 BOM",
        )
    if encoding == UTF16BE and data.startswith(BOM_UTF16LE):
        return DecodeError(
            ErrorCategory.REVERSED_BOM,
            0,
            2,
            "UTF-16BE stream begins with little-endian BOM",
        )
    # Note: in UTF-16LE the bytes FF FE are not a reversed BOM but the legal
    # non-character unit U+FFFE; likewise FE FF is U+FEFF data in UTF-16LE.
    # A reversed BOM is therefore only meaningful for an explicitly big-endian
    # reading that encounters the little-endian mark.
    if encoding == UTF32BE and data.startswith(BOM_UTF32LE):
        return DecodeError(
            ErrorCategory.REVERSED_BOM,
            0,
            4,
            "UTF-32BE stream begins with little-endian BOM",
        )
    return None
