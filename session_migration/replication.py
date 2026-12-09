from __future__ import annotations

import queue
import threading

from .models import Operation, monotonic_s
from .store import SessionStore
from .transport import InProcessTransport


class ReplicationError(RuntimeError):
    pass


class OrderedReplicator:
    """Single FIFO sender; ordering is established before queue insertion."""

    def __init__(self, transport: InProcessTransport, peer: SessionStore) -> None:
        self.transport = transport
        self.peer = peer
        self._queue: queue.Queue[Operation | None] = queue.Queue()
        self._thread = threading.Thread(
            target=self._worker,
            name="session-ordered-replicator",
            daemon=True,
        )
        self._errors: list[BaseException] = []
        self._error_lock = threading.Lock()
        self.applied_operations = 0

    def start(self) -> None:
        self._thread.start()

    def submit(self, operation: Operation) -> None:
        self._queue.put(operation)

    def drain(self, timeout: float = 30.0) -> None:
        self._queue.join()
        deadline = monotonic_s() + timeout
        while self._thread.is_alive() and self._queue.unfinished_tasks > 0 and monotonic_s() < deadline:
            self._thread.join(timeout=0.05)
        with self._error_lock:
            errors = list(self._errors)
        if errors:
            raise ReplicationError(f"replication failed: {errors[0]!r}") from errors[0]

    def close(self, timeout: float = 5.0) -> None:
        self._queue.put(None)
        self._thread.join(timeout=timeout)

    def _apply(self, operation: Operation) -> bool:
        applied = self.peer.apply_operation(operation)
        if applied:
            self.applied_operations += 1
        return applied

    def _worker(self) -> None:
        while True:
            operation = self._queue.get()
            try:
                if operation is None:
                    break
                self.transport.send_operation(operation, self._apply)
            except BaseException as exc:
                with self._error_lock:
                    self._errors.append(exc)
            finally:
                self._queue.task_done()
