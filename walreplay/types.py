"""Shared immutable types for WAL replay."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True, slots=True)
class WalRecord:
    lsn: int
    txid: int
    op_index: int
    key: bytes
    value: bytes
    flags: int = 0

    @property
    def payload(self) -> bytes:
        return self.key + self.value


@dataclass(frozen=True, slots=True)
class Frame:
    record: WalRecord
    source_offset: int
    length: int
    digest: str


@dataclass(frozen=True, slots=True)
class Anomaly:
    kind: str
    lsn: int
    source_offset: int | None
    end_lsn: int | None
    detail: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "lsn": self.lsn,
            "start_lsn": self.lsn,
            "end_lsn": self.end_lsn,
            "source_offset": self.source_offset,
            "detail": self.detail,
        }


@dataclass(slots=True)
class ScanResult:
    frames: list[Frame] = field(default_factory=list)
    anomalies: list[Anomaly] = field(default_factory=list)
    observed_lsns: set[int] = field(default_factory=set)
    bytes_consumed: int = 0
    trailing_bytes: int = 0
