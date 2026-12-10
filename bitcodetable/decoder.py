"""Compatibility decoder facade."""

from __future__ import annotations

from typing import Any, Iterator

from .codec import (
    decode_frame,
    decode_payload,
    encode_frame,
    encode_symbols,
    iter_decode_frame,
    iter_decode_payload,
)
from .table import CodeTable


class BitstreamDecoder:
    def __init__(self, table: CodeTable) -> None:
        self.table = table

    def decode(
        self,
        payload: bytes,
        *,
        symbol_count: int | None = None,
        as_bytes: bool = True,
    ) -> bytes | list[Any]:
        return decode_payload(
            self.table,
            payload,
            symbol_count=symbol_count,
            as_bytes=as_bytes,
        )

    def decode_frame(self, frame: bytes) -> bytes | list[Any]:
        return decode_frame(frame, self.table)

    def iter_symbols(
        self, payload: bytes, *, symbol_count: int | None = None
    ) -> Iterator[bytes | list[Any]]:
        return iter_decode_payload(
            self.table, payload, symbol_count=symbol_count
        )


Decoder = BitstreamDecoder

__all__ = [
    "BitstreamDecoder",
    "Decoder",
    "decode_frame",
    "decode_payload",
    "encode_frame",
    "encode_symbols",
    "iter_decode_frame",
    "iter_decode_payload",
]
