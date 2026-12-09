"""Database proxy: routing, bounded queueing, replay, connection migration."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum

from .clock import Clock
from .instance import DatabaseInstance, NotWritableError, StaleEpochError
from .ledger import BoundedQueue, CommitLedger


class RequestClass(str, Enum):
    CRITICAL = "CRITICAL"
    BEST_EFFORT = "BEST_EFFORT"


@dataclass
class WriteResult:
    key: int
    ok: bool
    latency: float
    req_class: RequestClass
    retried: bool = False
    queued: bool = False
    timed_out: bool = False
    connection_failed: bool = False


@dataclass
class Proxy:
    clock: Clock
    old_primary: DatabaseInstance
    candidate: DatabaseInstance
    ledger: CommitLedger
    queue_max_wait: float = 2.0
    backend_latency: float = 0.008
    connect_retry_budget: float = 0.15
    replay_rate_per_second: float = 2000.0
    # Injected per-attempt connection failure probability (network jitter).
    network_fault_p: float = 0.0
    rng: object = None
    route_to_new: bool = False
    frozen: bool = False
    current_epoch: int = 1
    connect_attempts: int = 0
    connect_failures: int = 0
    rebinds: int = 0
    long_connections: int = 0
    migrated_connections: int = 0
    _critical_queue: BoundedQueue = field(init=False)
    _best_effort_queue: BoundedQueue = field(init=False)

    def __post_init__(self) -> None:
        self._critical_queue = BoundedQueue(self.queue_max_wait, lambda: self.clock.now)
        self._best_effort_queue = BoundedQueue(self.queue_max_wait, lambda: self.clock.now)

    # -- routing control, driven by coordinator hooks ---------------------

    def enter_freeze(self) -> None:
        self.frozen = True

    def flip_route(self) -> None:
        self.frozen = False
        self.route_to_new = True

    def update_epoch(self, epoch: int) -> None:
        self.current_epoch = max(self.current_epoch, epoch)

    # -- connection handling ----------------------------------------------

    def _open_connection(self) -> bool:
        """Handshake with up to 3 retries inside a 150 ms budget (S2)."""
        delays = (0.005, 0.025, 0.100)
        for delay in delays:
            self.connect_attempts += 1
            if self.rng is None or self.rng.random() >= self.network_fault_p:
                return True
            # Backoff time is only spent after an actual failed handshake.
            self.clock.advance(delay)
        self.connect_failures += 1
        return False

    def migrate_long_connections(self, count: int, transparent: bool = True) -> None:
        """Drain and rebind long-lived sessions without client-visible TCP drop."""
        self.long_connections += count
        for _ in range(count):
            if self._open_connection():
                self.migrated_connections += 1
            else:
                self.rebinds += 1

    # -- write path --------------------------------------------------------

    def submit_write(self, key: int, req_class: RequestClass, epoch: int, lsn: int) -> WriteResult:
        start = self.clock.now
        self.ledger.open(key, start)

        if self.frozen:
            queue = (
                self._critical_queue
                if req_class == RequestClass.CRITICAL
                else self._best_effort_queue
            )
            queue.put(key)
            result = WriteResult(key, False, 0.0, req_class, queued=True)
            result.latency = self.clock.now - start
            return result

        return self._attempt_write(key, req_class, epoch, lsn, start, retried=False)

    def queue_depth(self) -> int:
        return len(self._critical_queue) + len(self._best_effort_queue)

    def drain_queues(self, epoch: int, lsn_of: callable) -> list[WriteResult]:
        """Drain one parallel batch; the engine re-schedules until empty.

        Replays spread across the pooled connections, i.e. finite parallel
        capacity rather than an artificial serial stall at route flip.
        Critical requests always jump the head of the line.
        """
        results: list[WriteResult] = []
        batch = max(1, int(self.replay_rate_per_second * 0.01))
        for queue, req_class in (
            (self._critical_queue, RequestClass.CRITICAL),
            (self._best_effort_queue, RequestClass.BEST_EFFORT),
        ):
            while batch > 0:
                head_wait = queue.head_wait()
                key = queue.items[0] if head_wait is not None else None
                if key is None:
                    break
                batch -= 1
                entry = self.ledger.get(key)
                if head_wait >= self.queue_max_wait:
                    queue.drop_head_timeout()
                    self.ledger.mark_aborted(key)
                    results.append(
                        WriteResult(
                            key, False, head_wait, req_class, timed_out=True, queued=True
                        )
                    )
                    continue
                queue.pop_front()
                results.append(
                    self._attempt_write(
                        key, req_class, epoch, lsn_of(key), entry.enqueue_at, retried=True
                    )
                )
        return results

    def expire_queued(self) -> list[WriteResult]:
        """Deadline eviction for requests whose 2s budget elapsed while frozen."""
        results: list[WriteResult] = []
        for queue, req_class in (
            (self._critical_queue, RequestClass.CRITICAL),
            (self._best_effort_queue, RequestClass.BEST_EFFORT),
        ):
            for key in queue.expire():
                entry = self.ledger.get(key)
                self.ledger.mark_aborted(key)
                results.append(
                    WriteResult(
                        key,
                        False,
                        self.clock.now - entry.enqueue_at,
                        req_class,
                        timed_out=True,
                        queued=True,
                    )
                )
        return results

    def _attempt_write(
        self,
        key: int,
        req_class: RequestClass,
        epoch: int,
        lsn: int,
        start: float,
        retried: bool,
    ) -> WriteResult:
        if not self._open_connection():
            self.ledger.mark_aborted(key)
            return WriteResult(
                key,
                False,
                self.clock.now - start,
                req_class,
                retried=retried,
                connection_failed=True,
            )

        backend = self.candidate if self.route_to_new else self.old_primary
        try:
            backend.write(key, epoch, lsn)
            # Semi-sync: candidate must durably ack before client success.
            if backend is self.old_primary:
                self.candidate.replicate(key, lsn)
            self.ledger.mark_committed(key)
            return WriteResult(
                key,
                True,
                self.clock.now - start + self.backend_latency,
                req_class,
                retried=retried,
            )
        except (StaleEpochError, NotWritableError):
            self.ledger.mark_replaying(key)
            # Topology moved underneath us: refresh route and replay once.
            self.route_to_new = True
            self.update_epoch(epoch)
            self.candidate.write(key, self.current_epoch, lsn)
            self.ledger.mark_committed(key)
            return WriteResult(
                key,
                True,
                self.clock.now - start + self.backend_latency,
                req_class,
                retried=True,
            )
