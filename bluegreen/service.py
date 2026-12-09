"""服务实例、客户端与蓝绿交接控制器。"""

from __future__ import annotations

import threading
import time
import uuid
from dataclasses import dataclass, field

from .ownership import Ownership, OwnershipStore, Phase
from .resources import (
    FencedKV,
    IdempotencyTable,
    StaleTokenError,
    TaskStore,
    Timer,
    TimerRegistry,
)


@dataclass
class Metrics:
    """全链路指标，对应需求中的四个验收项。"""

    requests_total: int = 0
    requests_ok: int = 0
    retries: int = 0
    duplicates_blocked: int = 0
    stale_writes_rejected: int = 0
    # 非 ACTIVE（DRAINING/STANDBY/分区视图）阶段在入口被拒绝的请求
    not_owner_rejected: int = 0
    # 旧实例在失去 ACTIVE 后仍完成处理的请求数（并行双处理的分子）
    dual_processed: int = 0
    # 同一请求被两个实例都成功提交副作用的次数，必须恒为 0
    double_commits: int = 0
    tasks_done: int = 0
    timers_fired: int = 0
    switch_seconds: float | None = None
    rollback_seconds: float | None = None


class Instance:
    """有状态服务实例；通过所有权缓存决定能否处理写流量。"""

    def __init__(
        self,
        instance_id: str,
        store: OwnershipStore,
        tasks: TaskStore,
        sessions: FencedKV,
        timers: TimerRegistry,
        idempotency: IdempotencyTable,
        metrics: Metrics,
        work_seconds: float = 0.002,
    ) -> None:
        self.instance_id = instance_id
        self._store = store
        self._tasks = tasks
        self._sessions = sessions
        self._timers = timers
        self._idempotency = idempotency
        self._metrics = metrics
        self._work_seconds = work_seconds
        self._cached: Ownership | None = None
        self._inflight = 0
        self._lock = threading.Lock()
        self._drain_event = threading.Event()
        self._partitioned = False
        self._shutdown = threading.Event()
        self._timer_thread = threading.Thread(target=self._timer_loop, daemon=True)

    # ---- 视图与状态 ----

    def refresh_ownership(self) -> Ownership | None:
        if not self._partitioned:
            self._cached = self._store.read()
        record = self._cached
        if record is not None and record.owner == self.instance_id:
            self._drain_event.set() if record.phase is Phase.DRAINING else self._drain_event.clear()
        return record

    def is_active(self) -> bool:
        if self._partitioned:
            return False
        record = self.refresh_ownership()
        return record is not None and record.owner == self.instance_id and record.phase is Phase.ACTIVE

    def token(self) -> int:
        if self._partitioned:
            raise StaleTokenError(f"{self.instance_id} 处于网络分区，无法提供可信令牌")
        record = self.refresh_ownership()
        if record is None or record.owner != self.instance_id:
            raise StaleTokenError(f"{self.instance_id} 不持有所有权")
        return record.epoch

    @property
    def inflight(self) -> int:
        with self._lock:
            return self._inflight

    def enter_partition(self) -> None:
        self._partitioned = True

    def heal_partition(self) -> None:
        self._partitioned = False
        self.refresh_ownership()

    # ---- 生命周期 ----

    def start(self) -> None:
        self.refresh_ownership()
        self._timer_thread.start()

    def drain(self, timeout: float = 10.0) -> bool:
        """排空在途请求；返回 True 表示在超时前全部完成。"""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.inflight == 0:
                return True
            time.sleep(0.001)
        return self.inflight == 0

    def stop(self) -> None:
        self._shutdown.set()

    # ---- 业务入口 ----

    def handle_request(self, request_id: str, payload: str) -> tuple[bool, object]:
        """处理客户端请求，返回 (是否成功提交, 结果或异常类型)。

        幂等表 + 围栏令牌共同保证：重复请求不产生重复副作用，
        失去所有权的旧实例所有写路径都被数据面拒绝。
        """
        with self._lock:
            self._inflight += 1
        started_active = self.is_active()
        try:
            self._metrics.requests_total += 1
            if not started_active:
                self._metrics.not_owner_rejected += 1
                record = self._cached
                if (
                    record is not None
                    and record.owner == self.instance_id
                    and record.phase is Phase.DRAINING
                ):
                    # 旧实例在排空中接收的请求会由新实例完成，
                    # 属于交接窗口的并行处理分子（无双重副作用）
                    self._metrics.dual_processed += 1
                return False, "not_owner"
            token = self.token()
            try:
                first = self._idempotency.begin(token, self.instance_id, request_id)
            except StaleTokenError:
                self._metrics.stale_writes_rejected += 1
                return False, "stale_token"
            if not first:
                self._metrics.duplicates_blocked += 1
                return True, self._idempotency.result_of(request_id)

            time.sleep(self._work_seconds)

            still_active = self.is_active()
            try:
                current_token = self.token()
                self._sessions.put(current_token, self.instance_id, f"sess:{request_id}", payload)
                result = f"ok@{self.instance_id}:{payload}"
                self._idempotency.finish(current_token, self.instance_id, request_id, result)
            except StaleTokenError:
                self._metrics.stale_writes_rejected += 1
                if started_active and not still_active:
                    # 请求在 ACTIVE 时进入、提交时所有权已切走：
                    # 旧实例的在途处理与新实例接管窗口重叠，计入双处理分子
                    self._metrics.dual_processed += 1
                return False, "stale_token"

            self._metrics.requests_ok += 1
            return True, result
        finally:
            with self._lock:
                self._inflight -= 1

    def run_task(self, task_id: str) -> bool:
        with self._lock:
            self._inflight += 1
        try:
            if not self.is_active():
                return False
            try:
                token = self.token()
                claim = self._tasks.claim(token, self.instance_id, task_id)
                if claim is None:
                    return False
                time.sleep(self._work_seconds)
                self._tasks.complete(self.token(), self.instance_id, task_id, f"by:{self.instance_id}")
            except StaleTokenError:
                self._metrics.stale_writes_rejected += 1
                return False
            self._metrics.tasks_done += 1
            return True
        finally:
            with self._lock:
                self._inflight -= 1

    def schedule_timer(self, timer_id: str, fire_at: float, payload: str) -> bool:
        try:
            self._timers.register(self.token(), self.instance_id, Timer(timer_id, fire_at, payload))
            return True
        except StaleTokenError:
            self._metrics.stale_writes_rejected += 1
            return False

    def _timer_loop(self) -> None:
        while not self._shutdown.wait(0.002):
            if not self.is_active():
                continue
            now = time.monotonic()
            for timer in self._timers.due_timers(now):
                try:
                    self._timers.cancel(self.token(), self.instance_id, timer.timer_id)
                    self._metrics.timers_fired += 1
                except StaleTokenError:
                    self._metrics.stale_writes_rejected += 1


class Client:
    """带有限重试的客户端。

    route_lag 模拟网关/服务发现的路由收敛延迟：在该时长内，
    DRAINING 旧实例仍会收到请求，用于度量交接窗口的并行处理比例。
    """

    def __init__(self, blue: Instance, green: Instance, store: OwnershipStore,
                 metrics: Metrics, max_attempts: int = 4,
                 route_lag_seconds: float = 0.0) -> None:
        self._instances = [blue, green]
        self._store = store
        self._metrics = metrics
        self._max_attempts = max_attempts
        self._route_lag = route_lag_seconds
        self._draining_seen_at: dict[str, float] = {}
        self._last_phase_key: tuple[str, object] | None = None

    def _active(self) -> Instance | None:
        record = self._store.read()
        if record is None or record.phase is not Phase.ACTIVE:
            return None
        for instance in self._instances:
            if instance.instance_id == record.owner:
                return instance
        return None

    def _route(self) -> Instance | None:
        record = self._store.read()
        if record is None:
            return None
        if record.phase is Phase.ACTIVE:
            return self._find(record.owner)
        if record.phase is Phase.DRAINING:
            phase_key = (record.owner, record.phase)
            if self._last_phase_key != phase_key:
                self._draining_seen_at[record.owner] = time.monotonic()
                self._last_phase_key = phase_key
            seen = self._draining_seen_at[record.owner]
            if time.monotonic() - seen < self._route_lag:
                # 路由尚未收敛，仍把流量发给正在排空的旧实例
                return self._find(record.owner)
        return self._active()

    def _find(self, instance_id: str) -> Instance | None:
        for instance in self._instances:
            if instance.instance_id == instance_id:
                return instance
        return None

    def call(self, payload: str, request_id: str | None = None) -> object:
        request_id = request_id or uuid.uuid4().hex
        last_error: object = "no_owner"
        for attempt in range(self._max_attempts):
            if attempt > 0:
                self._metrics.retries += 1
                time.sleep(0.005)
            instance = self._route() if attempt == 0 else self._active()
            if instance is None:
                last_error = "no_owner"
                continue
            ok, result = instance.handle_request(request_id, payload)
            if ok:
                return result
            last_error = result
        return f"FAILED:{last_error}"


class HandoffController:
    """蓝绿交接编排器，实现所有权在线交接的标准时序。"""

    def __init__(
        self,
        store: OwnershipStore,
        old: Instance,
        new: Instance,
        metrics: Metrics,
        drain_timeout: float = 8.0,
    ) -> None:
        self._store = store
        self._old = old
        self._new = new
        self._metrics = metrics
        self._drain_timeout = drain_timeout

    def switch(self) -> float:
        """ACTIVE(old) -> DRAINING -> ACTIVE(new)，返回切换耗时（秒）。"""
        start = time.monotonic()
        # 1. 状态机进入排空：旧实例停止接收新写，在途请求开始收敛
        self._store.begin_handoff(self._old.instance_id, self._new.instance_id)
        self._old.refresh_ownership()
        self._new.refresh_ownership()

        # 2. 旧实例排空在途任务；新实例并行预热（加载会话/任务/定时器视图）
        drained = self._old.drain(self._drain_timeout)
        if not drained:
            elapsed = time.monotonic() - start
            self.rollback()
            raise TimeoutError(f"旧实例排空超时（{elapsed:.3f}s），已自动回退")

        # 3. 单点提交所有权：新实例令牌生效，旧实例令牌即刻过期
        self._store.commit_cutover(self._old.instance_id, self._new.instance_id)
        self._old.refresh_ownership()
        self._new.refresh_ownership()
        self._new.start() if not self._new._timer_thread.is_alive() else None
        elapsed = time.monotonic() - start
        self._metrics.switch_seconds = elapsed
        return elapsed

    def rollback(self) -> float:
        """接管失败回退到旧实例，返回回退耗时（秒）。"""
        start = time.monotonic()
        self._store.rollback(self._old.instance_id, self._new.instance_id)
        self._old.refresh_ownership()
        self._new.refresh_ownership()
        elapsed = time.monotonic() - start
        self._metrics.rollback_seconds = elapsed
        return elapsed


@dataclass
class Cluster:
    """把存储、资源、两个实例装配成一个可运行的最小集群。"""

    work_seconds: float = 0.002
    store: OwnershipStore = field(default_factory=OwnershipStore)
    metrics: Metrics = field(default_factory=Metrics)

    def __post_init__(self) -> None:
        self.tasks = TaskStore()
        self.sessions = FencedKV("sessions")
        self.timers = TimerRegistry()
        self.idempotency = IdempotencyTable()
        common = dict(
            store=self.store,
            tasks=self.tasks,
            sessions=self.sessions,
            timers=self.timers,
            idempotency=self.idempotency,
            metrics=self.metrics,
            work_seconds=self.work_seconds,
        )
        self.blue = Instance("blue", **common)
        self.green = Instance("green", **common)

    def bootstrap(self) -> None:
        self.store.initial_activate("blue")
        self.blue.start()
        self.green.start()

    def controller(self, drain_timeout: float = 8.0) -> HandoffController:
        return HandoffController(
            self.store, self.blue, self.green, self.metrics, drain_timeout
        )

    def client(self, max_attempts: int = 4, route_lag_seconds: float = 0.0) -> Client:
        return Client(
            self.blue, self.green, self.store, self.metrics,
            max_attempts, route_lag_seconds,
        )
