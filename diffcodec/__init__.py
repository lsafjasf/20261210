"""Differential encoding readers with reference-region isolation."""

from .baseline import BaselineEncoder, BaselineReader
from .isolated import (
    IsolatedEncoder,
    IsolatedReader,
    StreamStats,
    WindowResult,
)

__all__ = [
    "BaselineEncoder",
    "BaselineReader",
    "IsolatedEncoder",
    "IsolatedReader",
    "StreamStats",
    "WindowResult",
]
