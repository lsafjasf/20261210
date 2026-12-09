from __future__ import annotations

import array
import json
import mmap
import os
import struct
import time
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator

from .errors import (
    ByteOrderMismatch,
    InvalidFormatError,
    MetadataTooLargeError,
    PayloadChecksumError,
)
from .format import (
    AUTO,
    FILE_ORDER,
    HEADER_SIZE,
    NATIVE,
    ORIGINAL,
    native_order,
    read_header,
    resolve_order,
    source_order as resolve_source_order,
    swap_items,
)

DEFAULT_CACHE_LIMIT = 64 * 1024 * 1024
_PROBE_ENTRY = struct.Struct("<Q")


@dataclass(frozen=True)
class Probe:
    index: int
    raw: bytes


class NumericReader:
    """Memory-mapped reader for cross-platform numeric files.

    ``source_order`` describes how the on-disk bytes should be interpreted.
    ``result_order`` controls the byte order of raw block views. Numeric
    values always retain the file's declared meaning.
    """

    def __init__(
        self,
        path: str | os.PathLike[str],
        *,
        source_order: str = ORIGINAL,
        result_order: str = NATIVE,
        verify_order: bool = True,
        cache_limit: int = DEFAULT_CACHE_LIMIT,
    ):
        started = time.perf_counter()
        self.path = Path(path)
        self._stream = None
        self._mm = None
        self.cache_limit = int(cache_limit)
        try:
            self._stream = self.path.open("rb")
            file_size = os.fstat(self._stream.fileno()).st_size
            header = read_header(self._stream, file_size)
            self.header = header
            self.dtype = header.dtype
            self.count = header.count
            self.declared_order = header.file_order
            self.source_order = resolve_source_order(source_order, header.file_order)
            self.result_order = self._normalize_result_order(result_order)
            if header.metadata_len > self.cache_limit:
                raise MetadataTooLargeError(
                    f"metadata uses {header.metadata_len} bytes, "
                    f"cache limit is {self.cache_limit}"
                )
            self._probes = self._read_probes()
            if verify_order and self.source_order != self.declared_order:
                raise ByteOrderMismatch(
                    f"file payload is {self.declared_order}-endian; "
                    f"{self.source_order}-endian was requested"
                )
            self._metadata_raw, self._metadata = self._read_metadata()
            self.shape = self._shape_from_metadata()
            self.cache_bytes = HEADER_SIZE + header.metadata_len + (
                header.probe_count * (8 + self.dtype.size)
            )
            if header.data_bytes:
                self._mm = mmap.mmap(
                    self._stream.fileno(), length=0, access=mmap.ACCESS_READ
                )
            self._struct = self._make_struct()
            self.load_seconds = time.perf_counter() - started
        except BaseException:
            self.close()
            raise

    @staticmethod
    def _normalize_result_order(order: str) -> str:
        if order in (ORIGINAL, FILE_ORDER):
            return ORIGINAL
        if order == AUTO:
            return ORIGINAL
        return resolve_order(order)

    def _make_struct(self) -> struct.Struct:
        prefix = "<" if self.source_order == "little" else ">"
        return struct.Struct(prefix + self.dtype.struct_char)

    def _read_probes(self) -> list[Probe]:
        probes: list[Probe] = []
        self._stream.seek(HEADER_SIZE)
        for _ in range(self.header.probe_count):
            prefix = self._stream.read(_PROBE_ENTRY.size)
            if len(prefix) != _PROBE_ENTRY.size:
                raise InvalidFormatError("truncated probe table")
            offset = _PROBE_ENTRY.unpack(prefix)[0]
            raw = self._stream.read(self.dtype.size)
            if len(raw) != self.dtype.size:
                raise InvalidFormatError("truncated probe sample")
            if offset % self.dtype.size or offset >= self.header.data_bytes:
                raise InvalidFormatError("probe offset is outside the payload")
            probes.append(Probe(index=offset // self.dtype.size, raw=raw))
        return probes

    def _read_metadata(self) -> tuple[bytes, dict[str, Any]]:
        if not self.header.metadata_len:
            return b"", {"shape": [self.count], "metadata": None}
        self._stream.seek(self.header.metadata_offset)
        raw = self._stream.read(self.header.metadata_len)
        if len(raw) != self.header.metadata_len:
            raise InvalidFormatError("truncated metadata")
        try:
            document = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise InvalidFormatError(f"invalid metadata JSON: {exc}") from exc
        if not isinstance(document, dict):
            raise InvalidFormatError("metadata must be a JSON object")
        return raw, document

    def _shape_from_metadata(self) -> tuple[int, ...]:
        shape = self._metadata.get("shape", [self.count])
        if not isinstance(shape, list) or not shape:
            raise InvalidFormatError("metadata shape must be a non-empty list")
        if any(not isinstance(dim, int) or dim < 0 for dim in shape):
            raise InvalidFormatError("metadata shape dimensions must be integers")
        product = 1
        for dim in shape:
            product *= dim
        if product != self.count:
            raise InvalidFormatError("metadata shape does not match item count")
        return tuple(shape)

    @property
    def metadata(self) -> Any:
        return self._metadata.get("metadata")

    @property
    def metadata_json(self) -> dict[str, Any]:
        return self._metadata

    @property
    def probes(self) -> tuple[Probe, ...]:
        return tuple(self._probes)

    @property
    def order_verifiable(self) -> bool:
        return bool(self._probes)

    def __len__(self) -> int:
        return self.count

    def _normalize_range(self, start: int, stop: int | None) -> tuple[int, int]:
        if stop is None:
            stop = self.count
        if start < 0:
            start += self.count
        if stop < 0:
            stop += self.count
        if start < 0 or stop < 0 or start > stop or stop > self.count:
            raise IndexError("numeric slice out of range")
        return start, stop

    def _data_view(self, start: int, stop: int) -> memoryview:
        if self._mm is None:
            return memoryview(b"")
        begin = self.header.data_offset + start * self.dtype.size
        end = self.header.data_offset + stop * self.dtype.size
        return memoryview(self._mm)[begin:end]

    def read(self, index: int) -> int | float:
        if index < 0:
            index += self.count
        if index < 0 or index >= self.count:
            raise IndexError("numeric index out of range")
        if self._mm is None:
            raise IndexError("numeric index out of range")
        offset = self.header.data_offset + index * self.dtype.size
        return self._struct.unpack_from(self._mm, offset)[0]

    def read_slice(self, start: int = 0, stop: int | None = None) -> array.array:
        start, stop = self._normalize_range(start, stop)
        values = array.array(self.dtype.array_char)
        if start != stop:
            values.frombytes(self._data_view(start, stop))
            if self.dtype.size > 1 and self.source_order != native_order():
                values.byteswap()
        return values

    def read_raw(
        self, start: int = 0, stop: int | None = None, *, order: str | None = None
    ) -> bytes | memoryview:
        """Return only the requested byte range.

        Original order is a zero-copy memory view into the mapping. Native
        order byte-swaps the requested range and never rewrites the file.
        """
        start, stop = self._normalize_range(start, stop)
        view = self._data_view(start, stop)
        wanted = self.result_order
        if order is not None:
            wanted = self._normalize_result_order(order)
        result_order = (
            self.declared_order if wanted == ORIGINAL else resolve_order(wanted)
        )
        if result_order == self.declared_order:
            return view
        if self.dtype.size == 1:
            return view
        return swap_items(view, self.dtype.size)

    def iter_blocks(self, block_items: int = 65536) -> Iterator[array.array]:
        if block_items <= 0:
            raise ValueError("block_items must be positive")
        for start in range(0, self.count, block_items):
            yield self.read_slice(start, min(start + block_items, self.count))

    def validate_payload(self) -> None:
        if self._mm is None:
            actual = zlib.crc32(b"") & 0xFFFFFFFF
        else:
            view = memoryview(self._mm)[
                self.header.data_offset : self.header.data_offset + self.header.data_bytes
            ]
            actual = zlib.crc32(view) & 0xFFFFFFFF
        if actual != self.header.payload_crc32:
            raise PayloadChecksumError(
                f"payload CRC32 is {actual:#010x}, expected "
                f"{self.header.payload_crc32:#010x}"
            )

    def info(self) -> dict[str, Any]:
        return {
            "path": str(self.path),
            "dtype": self.dtype.name,
            "count": self.count,
            "shape": list(self.shape),
            "declared_order": self.declared_order,
            "source_order": self.source_order,
            "result_order": self.result_order,
            "probes": len(self._probes),
            "order_verifiable": self.order_verifiable,
            "cache_bytes": self.cache_bytes,
            "payload_crc32": self.header.payload_crc32,
            "load_seconds": self.load_seconds,
        }

    def close(self) -> None:
        mm = getattr(self, "_mm", None)
        if mm is not None:
            try:
                mm.close()
            except BufferError:
                return
            if not mm.closed:
                return
            self._mm = None
        stream = getattr(self, "_stream", None)
        if stream is not None:
            stream.close()
            self._stream = None

    def __enter__(self) -> "NumericReader":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.close()
