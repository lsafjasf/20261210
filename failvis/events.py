"""Durable fault-event model.

Every flush failure produces a :class:`FaultEvent` whose id is unique and
whose lifecycle (``open`` -> ``recovered``) is persisted in an append-only
event log. The event id is propagated all the way to the client error, which
is what makes the failure attribution verifiable.
"""

from __future__ import annotations

import json
import os
import secrets
import time
from dataclasses import dataclass, field

STATE_OPEN = "open"
STATE_RECOVERED = "recovered"


def new_event_id(sequence: int) -> str:
    """Return an id of the form ``fault-00001-ab12cd34``."""
    return f"fault-{sequence:05d}-{secrets.token_hex(4)}"


@dataclass
class FaultEvent:
    """Description of one underlying flush failure."""

    event_id: str
    sequence: int
    target_write_id: str
    reason: str
    opened_at: float
    state: str = STATE_OPEN
    recovered_at: float | None = None
    recovery_ms: float | None = None
    meta: dict = field(default_factory=dict)

    def to_dict(self) -> dict:
        data = {
            "event_id": self.event_id,
            "sequence": self.sequence,
            "target_write_id": self.target_write_id,
            "reason": self.reason,
            "opened_at": self.opened_at,
            "state": self.state,
            "recovered_at": self.recovered_at,
            "recovery_ms": self.recovery_ms,
            "meta": self.meta,
        }
        return data

    @classmethod
    def from_dict(cls, data: dict) -> "FaultEvent":
        return cls(
            event_id=data["event_id"],
            sequence=data["sequence"],
            target_write_id=data["target_write_id"],
            reason=data["reason"],
            opened_at=data["opened_at"],
            state=data.get("state", STATE_OPEN),
            recovered_at=data.get("recovered_at"),
            recovery_ms=data.get("recovery_ms"),
            meta=data.get("meta", {}),
        )


class FaultEventLog:
    """Append-only JSON-lines log of fault events, fsynced on every write."""

    def __init__(self, path: str):
        self.path = path
        self._fh = None
        self._by_id: dict[str, FaultEvent] = {}
        self._sequence = 0

    def open(self) -> "FaultEventLog":
        directory = os.path.dirname(self.path)
        if directory:
            os.makedirs(directory, exist_ok=True)
        if os.path.exists(self.path):
            self._replay()
        self._fh = open(self.path, "ab", buffering=0)
        return self

    def _replay(self) -> None:
        with open(self.path, "rb") as handle:
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                event = FaultEvent.from_dict(json.loads(line.decode("utf-8")))
                self._by_id[event.event_id] = event
                if event.sequence > self._sequence:
                    self._sequence = event.sequence

    @property
    def sequence(self) -> int:
        return self._sequence

    def record_open(
        self, target_write_id: str, reason: str, opened_at: float, meta: dict | None = None
    ) -> FaultEvent:
        self._sequence += 1
        event = FaultEvent(
            event_id=new_event_id(self._sequence),
            sequence=self._sequence,
            target_write_id=target_write_id,
            reason=reason,
            opened_at=opened_at,
            meta=dict(meta or {}),
        )
        self._by_id[event.event_id] = event
        self._append(event)
        return event

    def record_recovery(self, event: FaultEvent, recovered_at: float) -> None:
        event.state = STATE_RECOVERED
        event.recovered_at = recovered_at
        event.recovery_ms = max(0.0, (recovered_at - event.opened_at) * 1000.0)
        self._append(event)

    def _append(self, event: FaultEvent) -> None:
        payload = json.dumps(event.to_dict(), separators=(",", ":")).encode("utf-8")
        self._fh.write(payload + b"\n")
        self._fh.flush()
        os.fsync(self._fh.fileno())

    def get(self, event_id: str) -> FaultEvent | None:
        return self._by_id.get(event_id)

    def events(self) -> list[FaultEvent]:
        return sorted(self._by_id.values(), key=lambda item: item.sequence)

    def open_events(self) -> list[FaultEvent]:
        return [event for event in self.events() if event.state == STATE_OPEN]

    def recover_pending(self, recovered_at: float | None = None) -> list[FaultEvent]:
        """Mark events that were still open at process start as recovered."""
        recovered_at = recovered_at if recovered_at is not None else time.monotonic()
        changed = []
        for event in self.open_events():
            event.state = STATE_RECOVERED
            event.recovered_at = recovered_at
            event.recovery_ms = max(0.0, (recovered_at - event.opened_at) * 1000.0)
            changed.append(event)
            self._append(event)
        return changed

    def close(self) -> None:
        if self._fh is not None:
            self._fh.close()
            self._fh = None
