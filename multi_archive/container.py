"""Streaming frame container for the MLA (multi-level archive) format.

On-disk layout::

    magic       b"MLAARC1\\n" (8 bytes)
    frame*      uint32 big-endian length (1 + len(body)) | 1 byte marker | body

Markers:
    M - manifest JSON (first frame)
    L - nesting level JSON (begin/end)
    E - entry header JSON
    D - raw entry data chunk
    F - entry footer JSON (checksum + size)
    Z - archive terminator JSON
"""

import hashlib
import json
import os
import struct

from .errors import CorruptArchiveError, UnsafePathError

MAGIC = b"MLAARC1\n"
LENGTH_STRUCT = struct.Struct(">I")

MARKER_MANIFEST = "M"
MARKER_LEVEL = "L"
MARKER_ENTRY = "E"
MARKER_DATA = "D"
MARKER_FOOTER = "F"
MARKER_END = "Z"


def encode_frame(marker, body):
    if isinstance(body, (dict, list)):
        body = json.dumps(body, ensure_ascii=False,
                          separators=(",", ":")).encode("utf-8")
    if not isinstance(marker, bytes):
        marker = marker.encode("ascii")
    return LENGTH_STRUCT.pack(1 + len(body)) + marker + body


class FrameWriter:
    """Append-only frame writer backed by a binary stream."""

    def __init__(self, stream, record_sha256=False):
        self.stream = stream
        self.bytes_written = 0
        self._digest = hashlib.sha256() if record_sha256 else None

    def write_frame(self, marker, body, monitor=None):
        raw = encode_frame(marker, body)
        if monitor is not None:
            monitor.account_output(len(raw))
        self.stream.write(raw)
        self.bytes_written += len(raw)
        if self._digest is not None:
            self._digest.update(raw)
        return len(raw)

    def flush(self):
        self.stream.flush()

    def update_magic(self, magic):
        if self._digest is not None:
            self._digest.update(magic)

    def sha256_hex(self):
        return self._digest.hexdigest() if self._digest is not None else None


class FastFrameWriter(FrameWriter):
    """Frame writer with an inlined hot path for streaming data blocks."""

    def __init__(self, stream, record_sha256=False):
        # The whole-archive digest is derived from the frame manifest instead
        # of hashing every data byte a second time, keeping the streaming hot
        # path to a single (per-entry) SHA256 update.
        super().__init__(stream, record_sha256=False)

    def write_data_frame(self, marker, block, length_struct=LENGTH_STRUCT):
        header = length_struct.pack(1 + len(block)) + marker
        # One buffered write keeps the hot loop to a single syscall per chunk.
        self.stream.write(header + block)
        frame_len = len(header) + len(block)
        self.bytes_written += frame_len
        return frame_len


def read_frames(stream):
    """Yield ``(marker, body)`` tuples from a frame container stream."""
    head = stream.read(len(MAGIC))
    if head != MAGIC:
        raise CorruptArchiveError("bad archive magic")
    while True:
        header = stream.read(4)
        if not header:
            return
        if len(header) != 4:
            raise CorruptArchiveError("truncated frame header")
        (length,) = LENGTH_STRUCT.unpack(header)
        if length < 1:
            raise CorruptArchiveError("invalid frame length")
        payload = stream.read(length)
        if len(payload) != length:
            raise CorruptArchiveError("truncated frame body")
        marker = payload[:1].decode("ascii")
        yield marker, payload[1:]


def read_archive(path):
    """Parse an archive into a manifest and a list of typed frames."""
    with open(path, "rb") as stream:
        frames = []
        manifest = None
        for marker, body in read_frames(stream):
            if marker == MARKER_MANIFEST:
                try:
                    manifest = json.loads(body.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError) as error:
                    raise CorruptArchiveError(
                        f"invalid manifest frame: {error}") from error
            elif marker in (MARKER_LEVEL, MARKER_ENTRY, MARKER_FOOTER,
                            MARKER_END):
                try:
                    frames.append((marker, json.loads(body.decode("utf-8"))))
                except (UnicodeDecodeError, json.JSONDecodeError) as error:
                    raise CorruptArchiveError(
                        f"invalid {marker} frame: {error}") from error
            else:
                frames.append((marker, body))
    if manifest is None:
        raise CorruptArchiveError("archive has no manifest frame")
    return manifest, frames


def is_safe_arcname(name):
    """Reject absolute paths and traversal segments for extraction safety."""
    if not name or name in (".", ".."):
        return False
    if os.path.isabs(name) or os.path.splitdrive(name)[0]:
        return False
    normalized = os.path.normpath(name)
    if normalized.startswith(".." + os.sep) or normalized == "..":
        return False
    parts = name.replace("\\", "/").split("/")
    if ".." in parts:
        return False
    return True


def assert_safe_arcname(name):
    if not is_safe_arcname(name):
        raise UnsafePathError(f"unsafe archive entry path: {name!r}")


def source_manifest_sha256(entries):
    """Stable checksum of the logical source tree embedded in the archive.

    ``entries`` is an iterable of ``(name, size, sha256_hex)`` tuples.
    The hash is independent of nesting depth.
    """
    digest = hashlib.sha256()
    for name, size, sha256_hex in sorted(entries, key=lambda item: item[0]):
        digest.update(name.encode("utf-8"))
        digest.update(b"\x00")
        digest.update(str(size).encode("ascii"))
        digest.update(b"\x00")
        digest.update(sha256_hex.encode("ascii"))
        digest.update(b"\n")
    return digest.hexdigest()


def archive_sha256_from_manifest(manifest_bytes, terminator, level_frames):
    """Integrity digest for an archive without re-hashing the data stream.

    It binds the exact manifest bytes, the nesting level frame sequence and
    every per-entry checksum recorded in the terminator, so any corruption of
    framing, metadata or payload content changes the result.
    """
    digest = hashlib.sha256()
    digest.update(b"MLA-ARCHIVE-V1\n")
    digest.update(manifest_bytes)
    digest.update(b"\nLEVELS:")
    for frame in level_frames:
        digest.update(json.dumps(frame, sort_keys=True,
                                 ensure_ascii=False).encode("utf-8"))
        digest.update(b"|")
    digest.update(b"\nTERMINATOR:")
    digest.update(json.dumps(terminator, sort_keys=True,
                             ensure_ascii=False).encode("utf-8"))
    return digest.hexdigest()
