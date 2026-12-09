"""Compression compatibility layer with multi-dictionary-version routing."""

from __future__ import annotations

import zlib
from typing import BinaryIO, Iterable, Iterator

from .frame import (
    HEADER_SIZE,
    TRAILER_SIZE,
    CorruptFrameError,
    Header,
    dict_tag,
    pack_header,
    pack_trailer,
    parse_header,
    unpack_trailer,
)
from .registry import DictionaryRegistry


class CompatLayer:
    """Routes each frame to the dictionary version named in its header."""

    def __init__(self, registry: DictionaryRegistry, level: int = 6) -> None:
        self._registry = registry
        self._level = level

    @property
    def registry(self) -> DictionaryRegistry:
        return self._registry

    def compress(self, data: bytes, version: int) -> bytes:
        dictionary = self._registry.get(version)
        compressor = zlib.compressobj(
            self._level, zlib.DEFLATED, zlib.MAX_WBITS, 9, 0, dictionary
        )
        payload = compressor.compress(data) + compressor.flush()
        return (
            pack_header(version, dict_tag(dictionary), len(payload))
            + payload
            + pack_trailer(data)
        )

    def sniff(self, buf: bytes) -> Header:
        """Identify the dictionary version with exactly one header read."""
        return parse_header(buf[:HEADER_SIZE])

    def decompress(self, frame: bytes) -> tuple[int, bytes]:
        header = self.sniff(frame)
        dictionary = self._registry.resolve(header.version, header.tag)
        end = HEADER_SIZE + header.payload_len
        if len(frame) < end + TRAILER_SIZE:
            raise CorruptFrameError("truncated frame")
        payload = frame[HEADER_SIZE:end]
        expected_crc = unpack_trailer(frame[end : end + TRAILER_SIZE])
        plain = self._inflate(payload, dictionary)
        if zlib.crc32(plain) & 0xFFFFFFFF != expected_crc:
            raise CorruptFrameError(
                "checksum mismatch: refusing to return decoded data"
            )
        return header.version, plain

    def decompress_batch(
        self, frames: Iterable[bytes]
    ) -> Iterator[tuple[int, bytes]]:
        for frame in frames:
            yield self.decompress(frame)

    def read_frame(self, stream: BinaryIO) -> tuple[int, bytes]:
        """Read one frame from a stream: one header read, then the body."""
        header = parse_header(_read_exact(stream, HEADER_SIZE))
        dictionary = self._registry.resolve(header.version, header.tag)
        body = _read_exact(stream, header.payload_len + TRAILER_SIZE)
        payload, trailer = body[: header.payload_len], body[header.payload_len :]
        plain = self._inflate(payload, dictionary)
        if zlib.crc32(plain) & 0xFFFFFFFF != unpack_trailer(trailer):
            raise CorruptFrameError(
                "checksum mismatch: refusing to return decoded data"
            )
        return header.version, plain

    @staticmethod
    def _inflate(payload: bytes, dictionary: bytes) -> bytes:
        decompressor = zlib.decompressobj(zlib.MAX_WBITS, dictionary)
        try:
            plain = decompressor.decompress(payload) + decompressor.flush()
        except zlib.error as exc:
            raise CorruptFrameError(f"inflate failed: {exc}") from exc
        if not decompressor.eof:
            raise CorruptFrameError("incomplete zlib stream")
        return plain


def _read_exact(stream: BinaryIO, size: int) -> bytes:
    chunks = []
    remaining = size
    while remaining > 0:
        chunk = stream.read(remaining)
        if not chunk:
            raise CorruptFrameError(
                f"unexpected EOF: wanted {remaining} more bytes"
            )
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)
