from __future__ import annotations

import array
import json
import os
import struct
import tempfile
import zlib
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from .format import (
    DTYPES,
    HEADER_SIZE,
    NATIVE,
    resolve_order,
    header_bytes,
    native_order,
    swap_items,
)

_PROBE_ENTRY = struct.Struct("<Q")


def _align(value: int, alignment: int = 8) -> int:
    return (value + alignment - 1) // alignment * alignment


def _encode_payload(
    data: Any, dtype_name: str, file_order: str
) -> tuple[bytes, int]:
    dtype = DTYPES[dtype_name]
    target = resolve_order(file_order)
    if isinstance(data, array.array):
        if data.typecode != dtype.array_char:
            raise TypeError(
                f"array typecode {data.typecode!r} does not match {dtype.name!r}"
            )
        raw = data.tobytes()
        count = len(data)
        if target != native_order():
            raw = swap_items(raw, dtype.size)
        return raw, count
    if isinstance(data, (bytes, bytearray, memoryview)):
        raw = bytes(data)
        if len(raw) % dtype.size:
            raise ValueError("raw data length is not a multiple of item size")
        return raw, len(raw) // dtype.size
    if isinstance(data, Iterable):
        try:
            values = array.array(dtype.array_char, data)
        except (OverflowError, TypeError) as exc:
            raise ValueError(f"data cannot be encoded as {dtype.name}: {exc}") from exc
        raw = values.tobytes()
        if target != native_order():
            raw = swap_items(raw, dtype.size)
        return raw, len(values)
    raise TypeError("data must be bytes-like, an array.array, or an iterable")


def _is_asymmetric(raw: bytes, item_size: int) -> bool:
    return item_size > 1 and raw != raw[::-1]


def _select_probes(raw: bytes, item_size: int, count: int, limit: int) -> list[int]:
    if item_size == 1 or count == 0 or limit <= 0:
        return []
    candidates: list[int] = []
    seen: set[int] = set()

    def add(index: int) -> None:
        if index in seen or len(candidates) >= limit:
            return
        start = index * item_size
        item = raw[start : start + item_size]
        if _is_asymmetric(item, item_size):
            seen.add(index)
            candidates.append(index)

    for index in range(min(count, 1024)):
        add(index)
    if count > 1024:
        for index in range(count - 1, max(1023, count - 1024), -1):
            add(index)
    if len(candidates) < limit and count > 2048:
        stride = max(1, count // 2048)
        for index in range(0, count, stride):
            add(index)
    if len(candidates) < limit:
        for index in range(count):
            add(index)
    return candidates


def _probe_table(raw: bytes, dtype_size: int, indices: list[int]) -> bytes:
    entries = []
    for index in indices:
        offset = index * dtype_size
        entries.append(_PROBE_ENTRY.pack(offset))
        entries.append(raw[offset : offset + dtype_size])
    return b"".join(entries)


def _metadata_bytes(shape: tuple[int, ...], metadata: Any) -> bytes:
    document = {"shape": list(shape), "metadata": metadata}
    return json.dumps(
        document, ensure_ascii=False, separators=(",", ":"), sort_keys=True
    ).encode("utf-8")


def write_numeric(
    path: str | os.PathLike[str],
    data: Any,
    dtype: str,
    *,
    byte_order: str = NATIVE,
    shape: tuple[int, ...] | list[int] | None = None,
    metadata: Any = None,
    probe_count: int = 4,
) -> Path:
    """Write a numeric file without loading it again after creation."""
    if dtype not in DTYPES:
        raise ValueError(f"unsupported dtype: {dtype!r}")
    if probe_count < 0:
        raise ValueError("probe_count must be non-negative")
    target = resolve_order(byte_order)
    raw, count = _encode_payload(data, dtype, target)
    dtype_info = DTYPES[dtype]
    shape_tuple = tuple(shape) if shape is not None else (count,)
    if not shape_tuple or any(dim < 0 for dim in shape_tuple):
        raise ValueError("shape must contain non-negative dimensions")
    if _product(shape_tuple) != count:
        raise ValueError("shape product does not match item count")

    probes = _select_probes(raw, dtype_info.size, count, probe_count)
    probe_blob = _probe_table(raw, dtype_info.size, probes)
    metadata_blob = _metadata_bytes(shape_tuple, metadata)
    metadata_offset = HEADER_SIZE + len(probe_blob)
    data_offset = _align(metadata_offset + len(metadata_blob))
    padding = b"\0" * (data_offset - metadata_offset - len(metadata_blob))
    payload_crc32 = zlib.crc32(raw) & 0xFFFFFFFF
    flags = 1 if probes else 0
    header = header_bytes(
        dtype=dtype_info,
        file_order=target,
        probe_count=len(probes),
        count=count,
        data_offset=data_offset,
        data_bytes=len(raw),
        payload_crc32=payload_crc32,
        metadata_offset=metadata_offset,
        metadata_len=len(metadata_blob),
        flags=flags,
    )

    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(
        prefix=destination.name + ".", suffix=".tmp", dir=destination.parent
    )
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(header)
            stream.write(probe_blob)
            stream.write(metadata_blob)
            stream.write(padding)
            stream.write(raw)
        os.replace(temporary, destination)
    except BaseException:
        try:
            os.unlink(temporary)
        except FileNotFoundError:
            pass
        raise
    return destination


def _product(values: tuple[int, ...]) -> int:
    product = 1
    for value in values:
        product *= value
    return product
