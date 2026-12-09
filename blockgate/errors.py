"""Stable error types for binary block consumption."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional


class BlockGateError(Exception):
    """Base class for all fail-closed block errors."""

    code = "block_gate_error"

    def __init__(
        self,
        message: str,
        *,
        offset: int,
        block_index: Optional[int] = None,
        payload_offset: Optional[int] = None,
        detail: Optional[str] = None,
    ) -> None:
        super().__init__(message)
        self.offset = int(offset)
        self.block_index = block_index
        self.payload_offset = payload_offset
        self.detail = detail

    def as_dict(self) -> dict[str, object]:
        return {
            "code": self.code,
            "message": str(self),
            "offset": self.offset,
            "block_index": self.block_index,
            "payload_offset": self.payload_offset,
            "detail": self.detail,
        }


class FileHeaderError(BlockGateError):
    code = "file_header"


class TruncatedError(BlockGateError):
    code = "truncated"


class FrameError(BlockGateError):
    code = "frame"


class SequenceError(BlockGateError):
    code = "sequence"


class IntegrityError(BlockGateError):
    code = "integrity"

    def __init__(
        self,
        message: str,
        *,
        offset: int,
        block_index: int,
        payload_offset: int,
        expected_crc: int,
        actual_crc: int,
    ) -> None:
        super().__init__(
            message,
            offset=offset,
            block_index=block_index,
            payload_offset=payload_offset,
            detail=(
                f"expected_crc=0x{expected_crc:08x}, "
                f"actual_crc=0x{actual_crc:08x}"
            ),
        )
        self.expected_crc = expected_crc
        self.actual_crc = actual_crc


class FooterError(BlockGateError):
    code = "footer"


class TrailingDataError(BlockGateError):
    code = "trailing_data"


class BlockSizeError(BlockGateError):
    code = "block_size"


@dataclass(frozen=True)
class ErrorLocation:
    """Exact location of a failed block or frame."""

    offset: int
    block_index: Optional[int]
    payload_offset: Optional[int]
    code: str

    @classmethod
    def from_error(cls, error: BlockGateError) -> "ErrorLocation":
        return cls(
            offset=error.offset,
            block_index=error.block_index,
            payload_offset=error.payload_offset,
            code=error.code,
        )
