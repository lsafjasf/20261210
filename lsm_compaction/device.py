"""Virtual block device used to make compaction I/O timing deterministic.

Real Python threads cannot overlap CPU work because of the GIL, but disk I/O
in a real storage engine is issued as concurrent requests and serviced in
parallel by the device. This module models that behavior with a logical clock:
each request occupies one of ``queue_depth`` parallel slots and consumes
``size / bandwidth`` device time. The calling thread blocks on the condition
variable until its virtual completion time arrives, so foreground queries keep
running on real wall-clock time while compaction throughput reflects genuine
device parallelism.
"""

from __future__ import annotations

import threading

class VirtualBlockDevice:
    def __init__(
        self,
        bytes_per_second: float,
        queue_depth: int,
        fixed_latency_seconds: float = 0.0005,
    ) -> None:
        self.bytes_per_second = bytes_per_second
        self.queue_depth = queue_depth
        self.fixed_latency_seconds = fixed_latency_seconds
        self._lock = threading.Lock()
        self._slot_free_at = [0.0 for _ in range(queue_depth)]
        self._virtual_now = 0.0

    def charge(self, size_bytes: int) -> float:
        """Charge one request against the least-loaded parallel slot.

        This is a standard multi-server queue: a request starts as soon as its
        assigned device slot is free, independent of requests on other slots.
        """
        with self._lock:
            slot_free = min(self._slot_free_at)
            slot = self._slot_free_at.index(slot_free)
            finish = slot_free + self.fixed_latency_seconds + size_bytes / self.bytes_per_second
            self._slot_free_at[slot] = finish
            self._virtual_now = max(self._slot_free_at)
            return finish

    def virtual_time(self) -> float:
        with self._lock:
            return self._virtual_now

    def reset(self) -> None:
        with self._lock:
            self._slot_free_at = [0.0 for _ in range(self.queue_depth)]
            self._virtual_now = 0.0
