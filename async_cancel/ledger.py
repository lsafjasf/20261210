"""Occupancy accounting shared by all requests in a runtime."""

from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Any

from .types import LiquidationProof


@dataclass(frozen=True, slots=True)
class Hold:
    """One request-owned resource reservation."""

    hold_id: int
    request_id: str
    kind: str
    size: int
    label: str | None = None


class OccupancyLedger:
    """Thread-safe reservations with per-request liquidation proofs."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._next_id = 0
        self._holds: dict[int, Hold] = {}
        self._request_total: dict[str, int] = {}
        self._request_released: dict[str, int] = {}
        self._request_bytes: dict[str, int] = {}
        self._request_slots: dict[str, int] = {}
        self._request_buffers: dict[str, int] = {}
        self._slots = 0
        self._buffers = 0
        self._bytes = 0
        self._peak_slots = 0
        self._peak_buffers = 0
        self._peak_bytes = 0
        self._released_total = 0

    def acquire(
        self,
        request_id: str,
        *,
        kind: str = "buffer",
        size: int = 0,
        label: str | None = None,
    ) -> Hold:
        if size < 0:
            raise ValueError("hold size must be non-negative")
        kind = kind.lower()
        if kind not in {"slot", "buffer", "hold"}:
            raise ValueError(f"unsupported hold kind: {kind}")
        with self._lock:
            self._next_id += 1
            hold = Hold(self._next_id, request_id, kind, int(size), label)
            self._holds[hold.hold_id] = hold
            self._request_total[request_id] = (
                self._request_total.get(request_id, 0) + 1
            )
            self._request_bytes[request_id] = (
                self._request_bytes.get(request_id, 0) + int(size)
            )
            self._bytes += int(size)
            if kind == "slot":
                self._slots += 1
                self._request_slots[request_id] = (
                    self._request_slots.get(request_id, 0) + 1
                )
                self._peak_slots = max(self._peak_slots, self._slots)
            else:
                self._buffers += 1
                self._request_buffers[request_id] = (
                    self._request_buffers.get(request_id, 0) + 1
                )
                self._peak_buffers = max(self._peak_buffers, self._buffers)
            self._peak_bytes = max(self._peak_bytes, self._bytes)
            return hold

    reserve = acquire

    def release(self, hold: Hold | int) -> bool:
        hold_id = hold.hold_id if isinstance(hold, Hold) else int(hold)
        with self._lock:
            held = self._holds.pop(hold_id, None)
            if held is None:
                return False
            self._released_total += 1
            self._request_released[held.request_id] = (
                self._request_released.get(held.request_id, 0) + 1
            )
            self._bytes -= held.size
            if held.kind == "slot":
                self._slots -= 1
            else:
                self._buffers -= 1
            return True

    def liquidate(self, request_id: str, *, timed_out: bool = False) -> LiquidationProof:
        with self._lock:
            owned = [h for h in self._holds.values() if h.request_id == request_id]
            for hold in owned:
                self._holds.pop(hold.hold_id, None)
                self._released_total += 1
                self._request_released[request_id] = (
                    self._request_released.get(request_id, 0) + 1
                )
                self._bytes -= hold.size
                if hold.kind == "slot":
                    self._slots -= 1
                else:
                    self._buffers -= 1
            total = self._request_total.get(request_id, 0)
            released = self._request_released.get(request_id, 0)
            return LiquidationProof(
                holds_total=total,
                holds_liquidated=released,
                accounted_bytes=self._request_bytes.get(request_id, 0),
                slots_returned=self._request_slots.get(request_id, 0),
                buffers_returned=self._request_buffers.get(request_id, 0),
                ledger_zero=not any(
                    h.request_id == request_id for h in self._holds.values()
                ),
                timed_out=timed_out,
            )

    settle = liquidate

    def outstanding(self, request_id: str) -> int:
        with self._lock:
            return sum(1 for h in self._holds.values() if h.request_id == request_id)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "holds_total": len(self._holds),
                "accounted_bytes": self._bytes,
                "slots_in_use": self._slots,
                "buffers_in_use": self._buffers,
                "peak_slots": self._peak_slots,
                "peak_buffers": self._peak_buffers,
                "peak_bytes": self._peak_bytes,
                "released_total": self._released_total,
                "ledger_zero": not self._holds,
            }

    @property
    def is_empty(self) -> bool:
        with self._lock:
            return not self._holds

    @property
    def accounted_bytes(self) -> int:
        with self._lock:
            return self._bytes
