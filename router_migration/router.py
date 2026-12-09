"""双代际路由器：预演、渐进放量、原子切流与快速回退。"""

from __future__ import annotations

import threading
import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Callable

from router_migration.metrics import MetricsRegistry
from router_migration.policy import select_generation
from router_migration.types import (
    GenState,
    Handler,
    Instance,
    MigrationConfig,
    RouteDecision,
    RouteRequest,
)


class RouterUnavailableError(RuntimeError):
    """目标实例在超时内拿不到处理许可（队列溢出）时抛出。"""


# 小于该阈值的许可等待视为无排队，避免纳秒级调度抖动污染正常 p99 统计。
QUEUE_EPSILON_MS = 0.05


@dataclass(frozen=True)
class RoutingTable:
    """不可变路由表快照，保证一次切换对所有在途请求原子可见。"""

    old: Instance
    new: Instance | None
    state: GenState
    ramp_percent: int
    revision: int


class _BoundedLimiter:
    """有界并发许可：满员时请求短暂排队，超时即拒绝而不是无限阻塞。"""

    def __init__(self, capacity: int) -> None:
        self._semaphore = threading.BoundedSemaphore(capacity)
        self.capacity = capacity

    def acquire(self, timeout: float) -> bool:
        return self._semaphore.acquire(timeout=timeout)

    def release(self) -> None:
        self._semaphore.release()


class _LRUCache:
    """线程安全的有界 LRU，用于重复任务结果复用（singleflight 结果缓存）。"""

    def __init__(self, capacity: int) -> None:
        self._capacity = capacity
        self._data: "OrderedDict[str, object]" = OrderedDict()
        self._lock = threading.Lock()

    def get(self, key: str) -> tuple[bool, object]:
        with self._lock:
            if key not in self._data:
                return False, None
            self._data.move_to_end(key)
            return True, self._data[key]

    def put(self, key: str, value: object) -> None:
        with self._lock:
            self._data[key] = value
            self._data.move_to_end(key)
            while len(self._data) > self._capacity:
                self._data.popitem(last=False)


class DualGenerationRouter:
    """管理新旧两个代际实例的迁移过程与请求分发。"""

    def __init__(
        self,
        old: Instance,
        new: Instance,
        config: MigrationConfig | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if new.generation <= old.generation:
            raise ValueError("新代际实例的 generation 必须大于旧代际")
        self._config = config or MigrationConfig()
        self._clock = clock
        self._lock = threading.RLock()
        self._inflight = 0
        self._drained = threading.Condition(self._lock)
        self._table = RoutingTable(
            old=old,
            new=new,
            state=GenState.IDLE,
            ramp_percent=0,
            revision=0,
        )
        self._limiters: dict[str, _BoundedLimiter] = {
            old.instance_id: _BoundedLimiter(self._config.queue_capacity),
            new.instance_id: _BoundedLimiter(self._config.queue_capacity),
        }
        self._dedupe = _LRUCache(self._config.dedupe_cache_size)
        self._dedupe_locks: dict[str, threading.Lock] = {}
        self._dedupe_guard = threading.Lock()
        self.metrics = MetricsRegistry(
            p99_limit_ms=self._config.normal_p99_limit_ms,
            convergence_limit_s=self._config.convergence_timeout_s,
        )

    @property
    def table(self) -> RoutingTable:
        return self._table

    def snapshot(self) -> RoutingTable:
        return self._table

    def _swap(self, *, state: GenState, ramp_percent: int) -> RoutingTable:
        with self._lock:
            self._table = RoutingTable(
                old=self._table.old,
                new=self._table.new,
                state=state,
                ramp_percent=ramp_percent,
                revision=self._table.revision + 1,
            )
            return self._table

    def begin_shadow(self) -> RoutingTable:
        """进入代际预演：主流量仍走旧代际，新代际只接收影子调用。"""
        with self._lock:
            if self._table.state not in (GenState.IDLE, GenState.ABORTED):
                raise RuntimeError(f"当前状态 {self._table.state.value} 不允许开启预演")
            return self._swap(state=GenState.SHADOW, ramp_percent=0)

    def begin_ramp(self, percent: int) -> RoutingTable:
        """从预演切入渐进放量，percent 为新代际承接的确定性流量百分比。"""
        with self._lock:
            if self._table.state not in (GenState.SHADOW, GenState.RAMPING):
                raise RuntimeError(f"当前状态 {self._table.state.value} 不允许开始放量")
            if not 0 < percent <= 100:
                raise ValueError("放量百分比必须在 (0, 100] 区间")
            return self._swap(state=GenState.RAMPING, ramp_percent=percent)

    def set_ramp(self, percent: int) -> RoutingTable:
        """原子调整放量比例（推进或回退阶梯共用同一入口）。"""
        with self._lock:
            if self._table.state != GenState.RAMPING:
                raise RuntimeError("仅 RAMPING 状态可调整放量比例")
            if not 0 <= percent <= 100:
                raise ValueError("放量百分比必须在 [0, 100] 区间")
            return self._swap(state=GenState.RAMPING, ramp_percent=percent)

    def rollback(self) -> RoutingTable:
        """快速回退：一步把全部流量切回旧代际并标记回退状态。"""
        with self._lock:
            if self._table.state in (GenState.IDLE, GenState.ROLLED_BACK):
                return self._table
            return self._swap(state=GenState.ROLLED_BACK, ramp_percent=0)

    def abort(self) -> RoutingTable:
        """废弃本次迁移，新代际不再接收任何流量。"""
        with self._lock:
            return self._swap(state=GenState.ABORTED, ramp_percent=0)

    def decide(self, request: RouteRequest) -> RouteDecision:
        """纯决策：依据当前不可变路由表为请求选择目标实例。"""
        table = self._table
        if table.state in (GenState.IDLE, GenState.ROLLED_BACK, GenState.ABORTED):
            return RouteDecision(table.old.instance_id, table.old.generation, False, 0.0, "stable-old")
        if table.state == GenState.SHADOW:
            return RouteDecision(table.old.instance_id, table.old.generation, True, 0.0, "shadow")
        picked_new = table.state == GenState.PROMOTED or select_generation(
            request.key, table.ramp_percent
        ) == 1
        if picked_new:
            assert table.new is not None
            reason = "promoted-new" if table.state == GenState.PROMOTED else "ramp-new"
            return RouteDecision(table.new.instance_id, table.new.generation, False, 0.0, reason)
        return RouteDecision(table.old.instance_id, table.old.generation, False, 0.0, "ramp-old")

    def _dedupe_lock_for(self, dedupe_key: str) -> threading.Lock:
        with self._dedupe_guard:
            lock = self._dedupe_locks.get(dedupe_key)
            if lock is None:
                lock = threading.Lock()
                self._dedupe_locks[dedupe_key] = lock
            return lock

    def _run_with_limiter(self, instance: Instance, handler: Handler, payload: object) -> object:
        limiter = self._limiters[instance.instance_id]
        queued_start = self._clock()
        if not limiter.acquire(self._config.acquire_timeout_s):
            raise RouterUnavailableError(
                f"实例 {instance.instance_id} 排队超过 {self._config.acquire_timeout_s}s"
            )
        queued_ms = (self._clock() - queued_start) * 1000.0
        try:
            start = self._clock()
            result = handler(payload)
            latency_ms = (self._clock() - start) * 1000.0
            return result, latency_ms, queued_ms
        finally:
            limiter.release()

    def dispatch(self, request: RouteRequest) -> object:
        """按当前路由表同步处理请求，含去重、短暂排队与失败自动回退路由。"""
        table = self._table
        decision = self.decide(request)
        target = table.new if decision.generation != table.old.generation else table.old
        assert target is not None

        cache_key = request.dedupe_key
        if cache_key is not None:
            hit, cached = self._dedupe.get(cache_key)
            if hit:
                self.metrics.record(latency_ms=0.0, queued=False, is_duplicate=True)
                return cached
            return self._dispatch_deduped(cache_key, target, request, decision, table)
        return self._dispatch_once(target, request, decision, table, cache_key=None)

    def _dispatch_deduped(
        self,
        cache_key: str,
        target: Instance,
        request: RouteRequest,
        decision: RouteDecision,
        table: RoutingTable,
    ) -> object:
        lock = self._dedupe_lock_for(cache_key)
        with lock:
            hit, cached = self._dedupe.get(cache_key)
            if hit:
                self.metrics.record(latency_ms=0.0, queued=False, is_duplicate=True)
                return cached
            return self._dispatch_once(target, request, decision, table, cache_key)

    def _dispatch_once(
        self,
        target: Instance,
        request: RouteRequest,
        decision: RouteDecision,
        table: RoutingTable,
        cache_key: str | None,
    ) -> object:
        with self._drained:
            self._inflight += 1
        start_wall = self._clock()
        queued = False
        failed_over = False
        terminal_error = False
        recorded = False
        try:
            try:
                result, _latency, queued_ms = self._run_with_limiter(
                    target, target.handler, request.payload
                )
                queued = queued_ms > QUEUE_EPSILON_MS
            except Exception:
                if target.instance_id == table.old.instance_id or table.new is None:
                    terminal_error = True
                    raise
                try:
                    result, _latency, queued_ms = self._run_with_limiter(
                        table.old, table.old.handler, request.payload
                    )
                    queued = queued_ms > QUEUE_EPSILON_MS
                    failed_over = True
                except Exception:
                    terminal_error = True
                    raise
            if decision.shadowed and table.new is not None:
                self._shadow_call(table.new, request)
            latency_ms = (self._clock() - start_wall) * 1000.0
            self.metrics.record(
                latency_ms=latency_ms,
                queued=queued,
                is_error=terminal_error,
                is_misroute=failed_over,
            )
            recorded = True
            if cache_key is not None:
                self._dedupe.put(cache_key, result)
            return result
        finally:
            if not recorded:
                self.metrics.record(latency_ms=0.0, queued=queued, is_error=True)
            with self._drained:
                self._inflight -= 1
                if self._inflight == 0:
                    self._drained.notify_all()

    def _shadow_call(self, new_instance: Instance, request: RouteRequest) -> None:
        """预演流量：影子结果不返回给调用方，异常仅记录不影响主请求。"""
        try:
            new_instance.handler(request.payload)
        except Exception:
            self.metrics.record(latency_ms=0.0, queued=False, is_misroute=True)

    def promote(self) -> RoutingTable:
        """全量切到新代际：100% 原子切流并停止向旧代际派发新请求。"""
        with self._lock:
            if self._table.state not in (GenState.RAMPING, GenState.SHADOW):
                raise RuntimeError(f"当前状态 {self._table.state.value} 不允许晋升")
            return self._swap(state=GenState.PROMOTED, ramp_percent=100)

    def wait_drain(self, timeout_s: float | None = None) -> bool:
        """等待切流后所有在途请求排空，返回是否在超时内收敛。"""
        deadline = self._clock() + (
            timeout_s if timeout_s is not None else self._config.convergence_timeout_s
        )
        start = self._clock()
        drained = True
        with self._drained:
            while self._inflight > 0:
                remaining = deadline - self._clock()
                if remaining <= 0:
                    drained = False
                    break
                self._drained.wait(timeout=remaining)
        if drained:
            self.metrics.mark_convergence((self._clock() - start) * 1000.0)
        return drained

    def promote_and_drain(self) -> tuple[RoutingTable, bool]:
        """晋升 + 收敛的组合入口，收敛成功即满足零错误路由的迁移完成条件。"""
        self.promote()
        return self._table, self.wait_drain()

    @property
    def inflight(self) -> int:
        with self._drained:
            return self._inflight

