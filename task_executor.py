"""Slot-capped task executor with slow-dependency bypass and priority aging.

Architecture
------------
A single asyncio event loop runs on a dedicated ``<prefix>-loop`` thread and
does all scheduling.  Blocking/sync work is delegated to a fixed
``ThreadPoolExecutor`` whose workers are named ``<prefix>-slot_N``; the number
of slot threads never exceeds ``max_slots`` regardless of load.  Slots model
*blocking* execution capacity: sync tasks hold a slot for their whole run,
and dependency calls acquire one while they are issued.  Pure async tasks
never hold a slot — the single loop thread serializes them naturally, so a
long wait (timer, dependency response) can never pin execution capacity and
the freed capacity is reallocated to runnable work immediately.

Slow dependencies are wrapped with an online bypass: the executor waits at
most ``bypass_timeout_s`` for the primary dependency and otherwise completes
the task from a fallback (e.g. a cached value), so a stalled dependency never
wedges a slot.

LOW priority tasks yield to NORMAL/HIGH work but are promoted by a deadline
timer after ``low_priority_defer_s`` (policy default 30s), bounding their
queueing delay without starving regular work.
"""

from __future__ import annotations

import asyncio
import collections
import heapq
import inspect
import itertools
import resource
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from enum import IntEnum
from typing import Any, Awaitable, Callable, Optional


class Priority(IntEnum):
    HIGH = 0
    NORMAL = 1
    LOW = 2


# Scheduling ranks: aged LOW tasks jump ahead of NORMAL so they cannot
# starve, but still behind genuinely HIGH priority work.
_RANK = {Priority.HIGH: 0, Priority.NORMAL: 2, Priority.LOW: 4}
_RANK_AGED_LOW = 1


@dataclass(frozen=True)
class DependencyOutcome:
    route: str  # "primary" or "fallback"
    value: Any


@dataclass(frozen=True)
class ExecutorConfig:
    max_slots: int = 4
    max_queue: int = 12000
    aging_tick_s: float = 0.005
    bypass_timeout_s: float = 0.02
    low_priority_defer_s: float = 30.0
    memory_limit_mib: int = 256
    shutdown_timeout_s: float = 10.0
    thread_name_prefix: str = "task-executor"


class QueueFullError(RuntimeError):
    """Raised when the executor's outstanding-task budget is exhausted."""


class ExecutorClosedError(RuntimeError):
    """Raised when submitting to an executor that is shutting down."""


class TaskHandle:
    """Returned by :meth:`TaskExecutor.submit`; wraps a concurrent Future."""

    __slots__ = (
        "task_id",
        "category",
        "priority",
        "future",
        "enqueued_at",
        "started_at",
        "completed_at",
    )

    def __init__(self, task_id: int, category: str, priority: Priority):
        self.task_id = task_id
        self.category = category
        self.priority = priority
        self.future: Future = Future()
        self.enqueued_at = 0.0
        self.started_at = 0.0
        self.completed_at = 0.0

    @property
    def queue_latency_s(self) -> Optional[float]:
        if self.started_at and self.enqueued_at:
            return self.started_at - self.enqueued_at
        return None

    @property
    def latency_s(self) -> Optional[float]:
        if self.completed_at and self.enqueued_at:
            return self.completed_at - self.enqueued_at
        return None


class _Entry:
    __slots__ = ("handle", "fn", "args", "kwargs", "is_sync", "heap_item")

    def __init__(self, handle, fn, args, kwargs):
        self.handle = handle
        self.fn = fn
        self.args = args
        self.kwargs = kwargs
        self.is_sync = not inspect.iscoroutinefunction(fn)
        # Mutable heap item: [rank, tiebreak_time, seq, self]
        self.heap_item: Optional[list] = None


class _SlotPool:
    """Logical execution slots; capacity is fixed at construction.

    Slots are acquired by the scheduler before dispatching a task and may be
    released mid-flight by async tasks that enter a long wait, then
    reacquired when the wait ends.  ``active`` never exceeds ``capacity``.
    """

    def __init__(self, capacity: int):
        self.capacity = capacity
        self.active = 0
        self.peak_active = 0
        self._waiters: "collections.deque[asyncio.Future]" = collections.deque()

    def _note_acquired(self) -> None:
        if self.active > self.peak_active:
            self.peak_active = self.active

    def try_acquire(self) -> bool:
        if self.active < self.capacity:
            self.active += 1
            self._note_acquired()
            return True
        return False

    async def acquire(self) -> None:
        if self.try_acquire():
            return
        loop = asyncio.get_running_loop()
        waiter = loop.create_future()
        self._waiters.append(waiter)
        await waiter  # slot ownership is transferred by release()

    def release(self) -> None:
        assert self.active > 0, "slot released more times than acquired"
        self.active -= 1
        while self._waiters:
            waiter = self._waiters.popleft()
            if not waiter.done():
                self.active += 1
                self._note_acquired()
                waiter.set_result(None)
                return

    @property
    def free(self) -> int:
        return self.capacity - self.active


class TaskExecutor:
    """Fixed-capacity task executor; see module docstring for the design."""

    def __init__(self, config: Optional[ExecutorConfig] = None):
        self.config = config or ExecutorConfig()
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._loop_thread: Optional[threading.Thread] = None
        self._pool: Optional[ThreadPoolExecutor] = None
        self._slots = _SlotPool(self.config.max_slots)
        self._heap: list = []
        self._seq = itertools.count()
        self._wakeup: Optional[asyncio.Event] = None
        self._aging_timer: Optional[asyncio.TimerHandle] = None
        self._accepting = False
        self._closing = False
        self._started = False
        self._state_lock = threading.Lock()
        self._drained = threading.Condition(self._state_lock)
        self._outstanding = 0
        self._metrics = {
            "submitted": 0,
            "completed": 0,
            "failed": 0,
            "cancelled": 0,
            "bypasses": 0,
            "dependency_timeouts": 0,
            "slot_reallocations": 0,
            "fallback_failures": 0,
            "aging_promotions": 0,
        }

    # ------------------------------------------------------------------
    # lifecycle
    # ------------------------------------------------------------------
    def start(self) -> None:
        if self._started:
            return
        self._loop = asyncio.new_event_loop()
        self._pool = ThreadPoolExecutor(
            max_workers=self.config.max_slots,
            thread_name_prefix=f"{self.config.thread_name_prefix}-slot",
        )
        self._accepting = True
        self._loop_thread = threading.Thread(
            target=self._run_loop,
            name=f"{self.config.thread_name_prefix}-loop",
            daemon=True,
        )
        self._loop_thread.start()
        self._started = True

    def _run_loop(self) -> None:
        assert self._loop is not None
        asyncio.set_event_loop(self._loop)
        self._wakeup = asyncio.Event()
        self._loop.create_task(self._scheduler())
        self._loop.run_forever()
        if self._aging_timer is not None:
            self._aging_timer.cancel()
            self._aging_timer = None
        pending = asyncio.all_tasks(self._loop)
        for task in pending:
            task.cancel()
        if pending:
            self._loop.run_until_complete(
                asyncio.gather(*pending, return_exceptions=True)
            )
        self._loop.close()

    def shutdown(self, timeout: Optional[float] = None) -> None:
        if not self._started:
            return
        timeout = self.config.shutdown_timeout_s if timeout is None else timeout
        self._accepting = False
        self._closing = True
        deadline = time.monotonic() + timeout
        with self._drained:
            while self._outstanding > 0:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not self._drained.wait(remaining):
                    raise TimeoutError("executor did not drain in time")
        assert self._loop is not None and self._loop_thread is not None
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._loop_thread.join(timeout)
        assert self._pool is not None
        self._pool.shutdown(wait=True)
        self._started = False

    def __enter__(self) -> "TaskExecutor":
        self.start()
        return self

    def __exit__(self, *exc) -> None:
        self.shutdown()

    # ------------------------------------------------------------------
    # submission (thread-safe)
    # ------------------------------------------------------------------
    def submit(
        self,
        fn: Callable,
        *args,
        priority: Priority = Priority.NORMAL,
        category: str = "general",
        **kwargs,
    ) -> TaskHandle:
        if not self._accepting or self._closing:
            raise ExecutorClosedError("executor is not accepting tasks")
        with self._state_lock:
            if self._outstanding >= self.config.max_queue:
                raise QueueFullError("executor queue is full")
            self._outstanding += 1
        handle = TaskHandle(next(self._seq), category, priority)
        handle.enqueued_at = time.perf_counter()
        entry = _Entry(handle, fn, args, kwargs)
        assert self._loop is not None
        self._loop.call_soon_threadsafe(self._enqueue, entry)
        return handle

    def _enqueue(self, entry: _Entry) -> None:
        handle = entry.handle
        item = [_RANK[handle.priority], handle.enqueued_at, handle.task_id, entry]
        entry.heap_item = item
        heapq.heappush(self._heap, item)
        with self._state_lock:
            self._metrics["submitted"] += 1
        if handle.priority == Priority.LOW:
            self._schedule_aging(handle.enqueued_at)
        self._wake_scheduler()

    def _wake_scheduler(self) -> None:
        if self._wakeup is not None:
            self._wakeup.set()

    def _schedule_aging(self, enqueued_at: float) -> None:
        """Ensure a one-shot timer exists for the next LOW promotion."""
        assert self._loop is not None
        delay = max(
            0.0,
            enqueued_at + self.config.low_priority_defer_s - time.perf_counter(),
        )
        when = self._loop.time() + delay
        if self._aging_timer is not None:
            if self._aging_timer.when() <= when:
                return  # existing timer fires early enough
            self._aging_timer.cancel()
        self._aging_timer = self._loop.call_at(when, self._promote_aged)

    # ------------------------------------------------------------------
    # scheduling (runs on the loop thread)
    # ------------------------------------------------------------------
    async def _scheduler(self) -> None:
        while True:
            while self._heap:
                entry: _Entry = self._heap[0][3]
                if entry.is_sync and not self._slots.try_acquire():
                    break  # every slot busy; wait for a release
                heapq.heappop(self._heap)
                entry.heap_item = None
                self._dispatch(entry)
            assert self._wakeup is not None
            self._wakeup.clear()
            # Sleep only when nothing can make progress: either the heap is
            # empty (wait for an enqueue) or every slot is busy (wait for a
            # release).  Any state change after clear() sets the event, and
            # any change before it is visible to this re-check, so no
            # wakeup can be lost.
            if not self._heap or self._slots.free == 0:
                await self._wakeup.wait()

    def _promote_aged(self) -> None:
        self._aging_timer = None
        if not self._heap:
            return
        now = time.perf_counter()
        defer = self.config.low_priority_defer_s
        promoted = 0
        next_deadline = None
        for item in self._heap:
            if item[0] != _RANK[Priority.LOW]:
                continue
            if now - item[1] >= defer:
                item[0] = _RANK_AGED_LOW
                promoted += 1
            elif next_deadline is None or item[1] < next_deadline:
                next_deadline = item[1]
        if promoted:
            heapq.heapify(self._heap)
            with self._state_lock:
                self._metrics["aging_promotions"] += promoted
            self._wake_scheduler()
        if next_deadline is not None:
            self._schedule_aging(next_deadline)

    def _dispatch(self, entry: _Entry) -> None:
        handle = entry.handle
        handle.started_at = time.perf_counter()
        if not entry.is_sync:
            assert self._loop is not None
            self._loop.create_task(self._run_async(entry))
        else:
            assert self._loop is not None and self._pool is not None
            call = entry.fn
            if entry.args or entry.kwargs:
                call = lambda: entry.fn(*entry.args, **entry.kwargs)  # noqa: E731
            aio_future = self._loop.run_in_executor(self._pool, call)
            aio_future.add_done_callback(
                lambda fut: self._finish_sync(entry, fut)
            )

    async def _run_async(self, entry: _Entry) -> None:
        try:
            result = await entry.fn(*entry.args, **entry.kwargs)
        except asyncio.CancelledError:
            self._settle(entry, cancelled=True)
            raise
        except BaseException as exc:
            self._settle(entry, error=exc)
        else:
            self._settle(entry, result=result)

    def _finish_sync(self, entry: _Entry, aio_future: "asyncio.Future") -> None:
        try:
            result = aio_future.result()
        except BaseException as exc:
            self._settle(entry, error=exc)
        else:
            self._settle(entry, result=result)
        finally:
            self._release_slot()

    def _settle(self, entry: _Entry, result=None, error=None, cancelled=False):
        handle = entry.handle
        handle.completed_at = time.perf_counter()
        if cancelled:
            handle.future.cancel()
            key = "cancelled"
        elif error is not None:
            handle.future.set_exception(error)
            key = "failed"
        else:
            handle.future.set_result(result)
            key = "completed"
        with self._drained:
            self._metrics[key] += 1
            self._outstanding -= 1
            if self._outstanding <= 0:
                self._drained.notify_all()

    def _release_slot(self) -> None:
        self._slots.release()
        self._wake_scheduler()

    # ------------------------------------------------------------------
    # in-task helpers (async tasks only)
    # ------------------------------------------------------------------
    async def wait_without_slot(self, awaitable: Awaitable) -> Any:
        """Await a long operation without holding execution capacity.

        Async tasks never occupy slots in this executor, so this is a
        semantic marker making the intent explicit at call sites: the wait
        cannot block runnable work.
        """
        return await awaitable

    async def run_dependency_with_bypass(
        self,
        awaitable: Awaitable,
        *,
        timeout: Optional[float] = None,
        fallback: Optional[Callable[[], Any]] = None,
    ) -> "DependencyOutcome":
        """Await a dependency online; bypass to ``fallback`` on timeout.

        A slot is acquired to issue the call (bounding the number of
        dependency calls in flight to ``max_slots``) and released while the
        response is awaited — counted as a slot reallocation — so a slow
        dependency never pins execution capacity.  A timeout does not fail
        the task: it completes with the fallback value instead.
        """
        timeout = self.config.bypass_timeout_s if timeout is None else timeout
        await self._slots.acquire()
        self._release_slot()
        with self._state_lock:
            self._metrics["slot_reallocations"] += 1
        try:
            value = await asyncio.wait_for(awaitable, timeout=timeout)
            return DependencyOutcome(route="primary", value=value)
        except asyncio.TimeoutError:
            with self._state_lock:
                self._metrics["dependency_timeouts"] += 1
                self._metrics["bypasses"] += 1
            if fallback is None:
                raise
            try:
                value = fallback()
            except BaseException:
                with self._state_lock:
                    self._metrics["fallback_failures"] += 1
                raise
            return DependencyOutcome(route="fallback", value=value)

    # ------------------------------------------------------------------
    # introspection
    # ------------------------------------------------------------------
    @property
    def metrics(self) -> dict:
        with self._state_lock:
            snapshot = dict(self._metrics)
        snapshot["peak_slots"] = self._slots.peak_active
        return snapshot

    def executor_threads(self) -> list:
        prefix = self.config.thread_name_prefix
        return sorted(
            t.name for t in threading.enumerate() if t.name.startswith(prefix)
        )

    def snapshot(self) -> dict:
        memory = read_memory_mib()
        with self._state_lock:
            metrics = dict(self._metrics)
            outstanding = self._outstanding
        return {
            "accepting": self._accepting,
            "closing": self._closing,
            "config": {
                "max_slots": self.config.max_slots,
                "max_queue": self.config.max_queue,
                "aging_tick_s": self.config.aging_tick_s,
                "bypass_timeout_s": self.config.bypass_timeout_s,
                "low_priority_defer_s": self.config.low_priority_defer_s,
                "memory_limit_mib": self.config.memory_limit_mib,
                "shutdown_timeout_s": self.config.shutdown_timeout_s,
                "thread_name_prefix": self.config.thread_name_prefix,
            },
            "executor_threads": self.executor_threads(),
            "thread_count": len(threading.enumerate()),
            "ready_heap": len(self._heap),
            "outstanding": outstanding,
            "states": {
                "completed": metrics["completed"],
                "failed": metrics["failed"],
                "cancelled": metrics["cancelled"],
            },
            "rss_mib": memory["rss_mib"],
            "max_rss_mib": memory["peak_rss_mib"],
            "memory": memory,
            "metrics": {**metrics, "peak_slots": self._slots.peak_active},
            "slots": {
                "active": self._slots.active,
                "capacity": self._slots.capacity,
                "free": self._slots.free,
                "peak_active": self._slots.peak_active,
            },
        }


def read_memory_mib() -> dict:
    rss_mib = 0.0
    vm_hwm_mib = 0.0
    try:
        with open("/proc/self/status", "r", encoding="ascii") as fh:
            for line in fh:
                if line.startswith("VmRSS:"):
                    rss_mib = float(line.split()[1]) / 1024.0
                elif line.startswith("VmHWM:"):
                    vm_hwm_mib = float(line.split()[1]) / 1024.0
    except OSError:
        pass
    ru_maxrss_mib = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0
    # ru_maxrss is preserved across execve on Linux, so it can reflect a
    # parent process's high-water mark rather than ours; VmHWM is the
    # accurate per-process peak RSS.
    peak = max(vm_hwm_mib, rss_mib)
    return {
        "rss_mib": round(rss_mib, 3),
        "peak_rss_mib": round(peak, 3),
        "vm_hwm_mib": round(vm_hwm_mib, 3),
        "ru_maxrss_mib": round(ru_maxrss_mib, 3),
    }
