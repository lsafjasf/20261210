from __future__ import annotations

import array
import struct
import sys
import zlib
from dataclasses import dataclass
from typing import BinaryIO

from .errors import InvalidFormatError

MAGIC = b"ENDNUMF\0"
VERSION = 1
HEADER_SIZE = 64
HEADER_STRUCT = struct.Struct("<8sHHBBHQQQIQQI")

LITTLE = "little"
BIG = "big"
NATIVE = "native"
ORIGINAL = "original"
AUTO = "auto"
FILE_ORDER = ORIGINAL

_ORDER_CODE = {LITTLE: 0, BIG: 1}
_CODE_ORDER = {code: order for order, code in _ORDER_CODE.items()}


@dataclass(frozen=True)
class DType:
    name: str
    code: int
    size: int
    struct_char: str
    array_char: str


_DTYPES = (
    DType("u8", 1, 1, "B", "B"),
    DType("i8", 2, 1, "b", "b"),
    DType("u16", 3, 2, "H", "H"),
    DType("i16", 4, 2, "h", "h"),
    DType("u32", 5, 4, "I", "I"),
    DType("i32", 6, 4, "i", "i"),
    DType("u64", 7, 8, "Q", "Q"),
    DType("i64", 8, 8, "q", "q"),
    DType("f16", 9, 2, "e", "e"),
    DType("f32", 10, 4, "f", "f"),
    DType("f64", 11, 8, "d", "d"),
)
DTYPES = {dtype.name: dtype for dtype in _DTYPES}
DTYPES_BY_CODE = {dtype.code: dtype for dtype in _DTYPES}


def native_order() -> str:
    return sys.byteorder


def resolve_order(order: str) -> str:
    if order == NATIVE:
        return native_order()
    if order in (LITTLE, BIG):
        return order
    raise ValueError(f"unsupported byte order: {order!r}")


def source_order(requested: str, declared: str) -> str:
    if requested in (AUTO, ORIGINAL, FILE_ORDER):
        return declared
    resolved = resolve_order(requested)
    return resolved


def opposite_order(order: str) -> str:
    return BIG if resolve_order(order) == LITTLE else LITTLE


def swap_items(data: bytes | bytearray | memoryview, item_size: int) -> bytes:
    if item_size == 1:
        return bytes(data)
    source = memoryview(data)
    if len(source) % item_size:
        raise ValueError("buffer length is not a multiple of item size")
    typecode = {2: "H", 4: "I", 8: "Q"}.get(item_size)
    if typecode is not None:
        values = array.array(typecode)
        values.frombytes(source)
        values.byteswap()
        return values.tobytes()
    result = bytearray(len(source))
    for start in range(0, len(source), item_size):
        result[start : start + item_size] = source[start : start + item_size][::-1]
    return bytes(result)


def header_bytes(
    *,
    dtype: DType,
    file_order: str,
    probe_count: int,
    count: int,
    data_offset: int,
    data_bytes: int,
    payload_crc32: int,
    metadata_offset: int,
    metadata_len: int,
    flags: int = 0,
) -> bytes:
    body = HEADER_STRUCT.pack(
        MAGIC,
        VERSION,
        dtype.code,
        _ORDER_CODE[resolve_order(file_order)],
        flags,
        probe_count,
        count,
        data_offset,
        data_bytes,
        payload_crc32 & 0xFFFFFFFF,
        metadata_offset,
        metadata_len,
        0,
    )
    checksum = zlib.crc32(body[:-4]) & 0xFFFFFFFF
    return body[:-4] + struct.pack("<I", checksum)


@dataclass(frozen=True)
class Header:
    dtype: DType
    file_order: str
    flags: int
    probe_count: int
    count: int
    data_offset: int
    data_bytes: int
    payload_crc32: int
    metadata_offset: int
    metadata_len: int


def read_header(stream: BinaryIO, file_size: int) -> Header:
    blob = stream.read(HEADER_SIZE)
    if len(blob) != HEADER_SIZE:
        raise InvalidFormatError("file is smaller than the numeric header")
    if zlib.crc32(blob[:-4]) & 0xFFFFFFFF != struct.unpack("<I", blob[-4:])[0]:
        raise InvalidFormatError("header checksum mismatch")
    fields = HEADER_STRUCT.unpack(blob)
    (
        magic,
        version,
        dtype_code,
        order_code,
        flags,
        probe_count,
        count,
        data_offset,
        data_bytes,
        payload_crc32,
        metadata_offset,
        metadata_len,
        _header_crc,
    ) = fields
    if magic != MAGIC:
        raise InvalidFormatError("unrecognized numeric file magic")
    if version != VERSION:
        raise InvalidFormatError(f"unsupported numeric file version: {version}")
    if dtype_code not in DTYPES_BY_CODE:
        raise InvalidFormatError(f"unsupported dtype code: {dtype_code}")
    if order_code not in _CODE_ORDER:
        raise InvalidFormatError(f"unsupported byte order code: {order_code}")
    dtype = DTYPES_BY_CODE[dtype_code]
    if data_bytes != count * dtype.size:
        raise InvalidFormatError("payload size does not match item count")
    if data_offset > file_size or data_offset + data_bytes > file_size:
        raise InvalidFormatError("payload extends past end of file")
    if metadata_offset > file_size or metadata_offset + metadata_len > file_size:
        raise InvalidFormatError("metadata extends past end of file")
    probe_end = HEADER_SIZE + probe_count * (8 + dtype.size)
    if metadata_offset < probe_end:
        raise InvalidFormatError("metadata overlaps probe table")
    if data_offset < metadata_offset + metadata_len:
        raise InvalidFormatError("payload overlaps metadata")
    if data_offset < HEADER_SIZE:
        raise InvalidFormatError("payload overlaps header")
    return Header(
        dtype=dtype,
        file_order=_CODE_ORDER[order_code],
        flags=flags,
        probe_count=probe_count,
        count=count,
        data_offset=data_offset,
        data_bytes=data_bytes,
        payload_crc32=payload_crc32,
        metadata_offset=metadata_offset,
        metadata_len=metadata_len,
    )
