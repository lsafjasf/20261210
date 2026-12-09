"""Errors raised by the tail-integrity aware file reader."""


class TailGuardError(Exception):
    """Base class for all tailguard failures."""


class TruncatedFileError(TailGuardError):
    """The file is missing bytes at the tail (footer/body lost).

    Raised instead of silently returning the partial payload that an
    unchecked read would have produced.
    """


class CorruptFileError(TailGuardError):
    """The file is present and full-length, but fails integrity checks."""


class FileReplacedError(TailGuardError):
    """The file was swapped (rename/replace) between open and read."""


class NoReadableVersionError(TailGuardError):
    """A multi-version container holds no complete, verified version."""
