from __future__ import annotations

import json
import threading
import time
from typing import Callable

from .models import Operation, Snapshot, canonical_json

class TransportError(RuntimeError):
    pass


class InProcessTransport:
    """Deterministic in-process transport used by the migration simulator."""

    def __init__(
        self,
        latency_s: float = 0.0,
        duplicate_deliveries: int = 0,
        flaky_transport: bool = False,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.latency_s = max(0.0, latency_s)
        self.duplicate_deliveries = max(0, duplicate_deliveries)
        self.flaky_transport = flaky_transport
        self._sleep = sleep
        self._snapshot_failure_pending = flaky_transport
        self._lock = threading.Lock()

        self.snapshot_attempts = 0
        self.operation_attempts = 0
        self.json_roundtrips = 0
        self.duplicate_deliveries_seen = 0
        self.transport_failures = 0
        self.snapshot_bytes = 0
        self.operation_bytes = 0
        self.delivered_operations = 0

    def _sleep_latency(self) -> None:
        if self.latency_s:
            self._sleep(self.latency_s)

    def send_snapshot(
        self,
        snapshot: Snapshot,
        handler: Callable[[dict], int],
    ) -> int:
        with self._lock:
            self.snapshot_attempts += 1
            payload = snapshot.to_dict()
            raw = canonical_json(payload)
            self.snapshot_bytes = len(raw)

        self._sleep_latency()

        with self._lock:
            if self._snapshot_failure_pending:
                self._snapshot_failure_pending = False
                self.transport_failures += 1
                raise TransportError("simulated transient snapshot transport failure")

        decoded = json.loads(raw.decode("utf-8"))
        with self._lock:
            self.json_roundtrips += 1
        return handler(decoded)

    def send_operation(
        self,
        operation: Operation,
        handler: Callable[[Operation], bool],
    ) -> bool:
        with self._lock:
            self.operation_attempts += 1
            raw = canonical_json(operation.to_dict())
            self.operation_bytes += len(raw)

        self._sleep_latency()
        decoded = Operation.from_dict(json.loads(raw.decode("utf-8")))
        with self._lock:
            self.json_roundtrips += 1

        applied = handler(decoded)
        with self._lock:
            self.delivered_operations += 1

        for _ in range(self.duplicate_deliveries):
            self._sleep_latency()
            duplicate_applied = handler(decoded)
            if duplicate_applied is False:
                with self._lock:
                    self.duplicate_deliveries_seen += 1

        return applied

    def stats(self) -> dict[str, int]:
        with self._lock:
            return {
                "duplicate_deliveries": self.duplicate_deliveries_seen,
                "json_roundtrip": self.json_roundtrips,
                "snapshot_bytes": self.snapshot_bytes,
                "operation_bytes": self.operation_bytes,
                "delivered_operations": self.delivered_operations,
                "snapshot_attempts": self.snapshot_attempts,
                "operation_attempts": self.operation_attempts,
                "transport_failures": self.transport_failures,
            }
