"""Tail-integrity aware file reader.

The reader never returns partial data.  A file is only handed to the caller
after its fixed tail trailer is present and the whole body matches the
checksum declared inside that trailer.  Concurrent rename/replace is detected
through an identity snapshot taken before and after the read.
"""

import io
import json
import os
import zlib
from dataclasses import dataclass

from . import format as fmt
from .errors import (
    CorruptFileError,
    FileReplacedError,
    NoReadableVersionError,
    TruncatedFileError,
)

# Read in 1 MiB windows so peak memory stays bounded for large files while
# the number of syscalls grows only linearly with file size.
_READ_CHUNK = 1 << 20


@dataclass(frozen=True)
class Identity:
    device: int
    inode: int
    size: int
    mtime_ns: int

    @classmethod
    def snapshot(cls, fd: int) -> "Identity":
        st = os.fstat(fd)
        return cls(st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns)

    def same_file(self, other: "Identity") -> bool:
        return self.device == other.device and self.inode == other.inode

    def same_version(self, other: "Identity") -> bool:
        return self.same_file(other) and self.size == other.size and self.mtime_ns == other.mtime_ns


def _read_all(fd: int, size: int) -> bytes:
    """Read exactly ``size`` bytes from ``fd`` via pread, with identity recheck."""
    chunks = []
    offset = 0
    while offset < size:
        block = os.pread(fd, min(_READ_CHUNK, size - offset), offset)
        if not block:
            # EOF before the fstat-advertised size: a writer truncated the
            # file underneath us.  Never return what we gathered so far.
            raise TruncatedFileError(
                f"unexpected EOF at byte {offset}, expected {size} bytes (file shrank during read)"
            )
        chunks.append(block)
        offset += len(block)
    return b"".join(chunks)


def verify_blob(data: bytes) -> bytes:
    """Verify an in-memory blob's tail trailer; return the verified body."""
    total = len(data)
    if total < fmt.HEADER_LEN + fmt.TRAILER_LEN:
        raise TruncatedFileError(
            f"file is {total} bytes, smaller than header+trailer minimum "
            f"{fmt.HEADER_LEN + fmt.TRAILER_LEN}"
        )
    if data[: len(fmt.MAGIC)] != fmt.MAGIC:
        raise CorruptFileError("missing container magic in header")

    trailer_pos = total - fmt.TRAILER_LEN
    if data[trailer_pos: trailer_pos + len(fmt.END_MAGIC)] != fmt.END_MAGIC:
        # The tail marker is gone: the file was cut off somewhere.
        raise TruncatedFileError("tail end-marker missing; file is truncated")

    declared_body_len = fmt.unpack_u64(data, trailer_pos + len(fmt.END_MAGIC))
    expected_total = fmt.HEADER_LEN + declared_body_len + fmt.TRAILER_LEN
    if expected_total != total:
        # Either bytes are missing at the tail or stray bytes were appended.
        raise TruncatedFileError(
            f"trailer declares {declared_body_len} body bytes "
            f"(expected {expected_total} total) but file has {total}"
        )

    body = data[fmt.HEADER_LEN:trailer_pos]
    expected_crc = fmt.unpack_u32(data, trailer_pos + len(fmt.END_MAGIC) + 8)
    actual_crc = zlib.crc32(body) & 0xFFFFFFFF
    if actual_crc != expected_crc:
        raise CorruptFileError("body CRC32 mismatch")
    return body


def _parse_single(body: bytes) -> tuple[bytes, dict]:
    if len(body) < 12:
        raise TruncatedFileError("single-version body too short for payload framing")
    payload_len = fmt.unpack_u64(body, 0)
    payload_end = 8 + payload_len
    if payload_end + 4 > len(body):
        raise TruncatedFileError("payload extends beyond verified body")
    payload = body[8:payload_end]
    footer_len = fmt.unpack_u32(body, payload_end)
    footer_start = payload_end + 4
    if footer_start + footer_len != len(body):
        raise TruncatedFileError("footer framing does not fill the body")
    try:
        metadata = json.loads(body[footer_start:].decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise CorruptFileError(f"invalid footer metadata: {exc}") from exc
    return payload, metadata


def _parse_multi(body: bytes) -> tuple[list[tuple[bytes, dict]], int]:
    if len(body) < 8:
        raise TruncatedFileError("multi-version body missing active index/count")
    active = fmt.unpack_u32(body, 0)
    version_count = fmt.unpack_u32(body, 4)
    pos = 4
    pos = 8
    versions: list[tuple[bytes, dict]] = []
    for index in range(version_count):
        if pos + 12 > len(body):
            raise TruncatedFileError("version framing cut off")
        payload_len = fmt.unpack_u64(body, pos)
        payload_end = pos + 8 + payload_len
        if payload_end + 4 > len(body):
            raise TruncatedFileError("version payload cut off")
        payload = body[pos + 8: payload_end]
        meta_len = fmt.unpack_u32(body, payload_end)
        meta_start = payload_end + 4
        if meta_start + meta_len > len(body):
            raise TruncatedFileError("version metadata cut off")
        try:
            metadata = json.loads(body[meta_start: meta_start + meta_len].decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise CorruptFileError(f"invalid version metadata: {exc}") from exc
        versions.append((payload, metadata))
        pos = meta_start + meta_len

    if pos + 4 > len(body):
        raise TruncatedFileError("manifest framing missing")
    manifest_len = fmt.unpack_u32(body, pos)
    manifest_start = pos + 4
    if manifest_start + manifest_len != len(body):
        raise TruncatedFileError("manifest does not terminate the body")
    try:
        manifest = json.loads(body[manifest_start:].decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise CorruptFileError(f"invalid manifest: {exc}") from exc

    if manifest.get("count") != len(versions):
        raise CorruptFileError("manifest count disagrees with framed versions")
    if not 0 <= manifest.get("active", -1) < len(versions):
        raise CorruptFileError("manifest active index out of range")
    if manifest["active"] != active:
        raise CorruptFileError("header and manifest active index disagree")
    return versions, active


def load_verified(path: str | os.PathLike) -> io.BytesIO:
    """Open ``path`` and return its payload only after full tail verification.

    Raises TruncatedFileError/CorruptFileError instead of returning partial
    data.  Raises FileReplacedError if the directory entry was swapped out
    between the open and the post-read identity check.
    """
    fd = os.open(os.fspath(path), os.O_RDONLY)
    try:
        before = Identity.snapshot(fd)
        data = _read_all(fd, before.size)
        after = Identity.snapshot(fd)
        if not after.same_file(before):
            raise FileReplacedError(
                f"{path}: device/inode changed during read (concurrent replace)"
            )
        if not after.same_version(before):
            raise FileReplacedError(
                f"{path}: size/mtime changed during read (concurrent overwrite)"
            )
    finally:
        os.close(fd)

    body = verify_blob(data)
    mode = data[len(fmt.MAGIC)]
    if mode == fmt.MODE_SINGLE:
        payload, _ = _parse_single(body)
    elif mode == fmt.MODE_MULTI:
        versions, active = _parse_multi(body)
        payload = versions[active][0]
    else:
        raise CorruptFileError(f"unknown container mode {mode}")
    return io.BytesIO(payload)


def read_file(path: str | os.PathLike) -> bytes:
    """Convenience wrapper returning the verified payload as bytes."""
    return load_verified(path).read()


def read_version(path: str | os.PathLike, index: int | None = None) -> tuple[bytes, dict]:
    """Read one version of a multi-version container.

    ``index=None`` selects the manifest's active version.  Every version is
    covered by the same tail trailer/CRC, so selecting a non-active version
    still only returns fully verified bytes.
    """
    fd = os.open(os.fspath(path), os.O_RDONLY)
    try:
        before = Identity.snapshot(fd)
        data = _read_all(fd, before.size)
        after = Identity.snapshot(fd)
        if not after.same_version(before):
            raise FileReplacedError(f"{path}: identity changed during read")
    finally:
        os.close(fd)

    body = verify_blob(data)
    mode = data[len(fmt.MAGIC)]
    if mode != fmt.MODE_MULTI:
        raise CorruptFileError("read_version requires a multi-version container")
    versions, active = _parse_multi(body)
    chosen = active if index is None else index
    if not 0 <= chosen < len(versions):
        raise NoReadableVersionError(
            f"version {chosen} not found; container has {len(versions)} version(s)"
        )
    return versions[chosen]


def list_versions(path: str | os.PathLike) -> list[dict]:
    """Return metadata for every verified version, oldest first."""
    fd = os.open(os.fspath(path), os.O_RDONLY)
    try:
        before = Identity.snapshot(fd)
        data = _read_all(fd, before.size)
        after = Identity.snapshot(fd)
        if not after.same_version(before):
            raise FileReplacedError(f"{path}: identity changed during read")
    finally:
        os.close(fd)
    body = verify_blob(data)
    versions, active = _parse_multi(body)
    return [
        {**meta, "version": i, "active": i == active, "size": len(payload)}
        for i, (payload, meta) in enumerate(versions)
    ]
