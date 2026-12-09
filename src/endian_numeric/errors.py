class NumericFileError(Exception):
    """Base error for malformed or incompatible numeric files."""


class InvalidFormatError(NumericFileError):
    """The file header or metadata is structurally invalid."""


class ByteOrderMismatch(NumericFileError):
    """The caller requested a byte order that disagrees with the file payload."""


class PayloadChecksumError(NumericFileError):
    """The payload checksum does not match the bytes on disk."""


class MetadataTooLargeError(NumericFileError):
    """Metadata exceeds the configured in-memory cache budget."""
