"""Dictionary-versioned compression compatibility layer."""

from .frame import (
    CorruptFrameError,
    FrameError,
    Header,
    UnknownVersionError,
)
from .layer import CompatLayer
from .registry import DictionaryRegistry

__all__ = [
    "CompatLayer",
    "CorruptFrameError",
    "DictionaryRegistry",
    "FrameError",
    "Header",
    "UnknownVersionError",
]
