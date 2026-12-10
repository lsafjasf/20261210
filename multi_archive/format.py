"""Backward-compatible aliases for the MLA container format."""

from .container import (
    MAGIC,
    MARKER_DATA,
    MARKER_END,
    MARKER_ENTRY,
    MARKER_FOOTER,
    MARKER_LEVEL,
    MARKER_MANIFEST,
    FrameWriter,
    encode_frame,
    read_frames,
)

ArchiveWriter = FrameWriter

__all__ = [
    "ArchiveWriter",
    "FrameWriter",
    "MAGIC",
    "MARKER_DATA",
    "MARKER_END",
    "MARKER_ENTRY",
    "MARKER_FOOTER",
    "MARKER_LEVEL",
    "MARKER_MANIFEST",
    "encode_frame",
    "read_frames",
]
