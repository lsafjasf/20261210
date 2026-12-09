"""协调者仲裁、领导者接管与确定性定局。

模块分三层：
``CoordinatorQuorum`` 是协调者副本共享的复制状态（epoch + 事务注册表 +
持久裁决），``Coordinator`` 是某个任期内的领导者逻辑，
``CoordinatorGroup`` 负责故障检测、选举与准入闸门。
"""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from enum import Enum

from .participant import Participant
from .storage import DecisionStore, FenceError, Outcome


class TxnStatus(str, Enum):
    PREPARING = "PREPARING"
    PREPARED = "PREPARED"
    DECIDED = "DECIDED"


class TxnState:
    def __init__(self, txn_id: str, participants: list[str], epoch: int) -> None:
        self.txn_id = txn_id
        self.participants = list(participants)
        self.epoch = epoch
        self.status = TxnStatus.PREPARING
        self.votes: dict[str, bool] = {}
        self.outcome: Outcome | None = None

    def all_votes_in(self) -> bool:
        return len(self.votes) == len(self.participants)

    def deterministic_outcome(self) -> Outcome:
        """唯一裁决规则：全部参与者都投 yes 才提交，否则回滚。

        该规则只依赖已持久化的投票集合，任何接管者在相同状态上
        必然得到相同结论，因此裁决与领导者身份无关、天然确定。
        """
        if len(self.votes) != len(self.participants):
            return Outcome.ABORT
        return Outcome.COMMIT if all(self.votes.values()) else Outcome.ABORT


class CoordinatorQuorum:
    """协调者集群的复制状态，模拟多数派共识日志。"""

    def __init__(self, decision_store: DecisionStore | None = None) -> None:
        self._lock = threading.Lock()
        self._epoch = 0
        self._leader_id: int | None = None
        self._txns: dict[str, TxnState] = {}
        self.decisions = decision_store or DecisionStore()

    def epoch(self) -> int:
        return self._epoch

    def leader_id(self) -> int | None:
        return self._leader_id

    def bootstrap_leader(self, leader_id: int) -> int:
        """初始化首个领导者任期（epoch 从 1 开始）。"""
        with self._lock:
            if self._leader_id is not None:
                raise RuntimeError("leader already bootstrapped")
            self._epoch = 1
            self._leader_id = leader_id
            return self._epoch

    def advance_epoch(self, new_leader_id: int) -> int:
        """选举：单调递增 epoch 并更换领导者，旧任期立即失效。"""
        with self._lock:
            self._epoch += 1
            self._leader_id = new_leader_id
            return self._epoch

    def register(self, txn_id: str, participants: list[str], epoch: int) -> TxnState:
        with self._lock:
            state = self._txns.get(txn_id)
            if state is None:
                state = TxnState(txn_id, participants, epoch)
                self._txns[txn_id] = state
            return state

    def record_vote(self, txn_id: str, participant: str, vote: bool, epoch: int) -> None:
        with self._lock:
            state = self._txns[txn_id]
            if epoch < state.epoch:
                raise FenceError(f"stale vote epoch {epoch} < {state.epoch} for {txn_id}")
            state.votes[participant] = vote
            if state.all_votes_in():
                state.status = TxnStatus.PREPARED

    def mark_prepared(self, txn_id: str) -> None:
        with self._lock:
            self._txns[txn_id].status = TxnStatus.PREPARED

    def get(self, txn_id: str) -> TxnState:
        with self._lock:
            return self._txns[txn_id]

    def undecided_transactions(self) -> list[TxnState]:
        with self._lock:
            return [
                state
                for state in self._txns.values()
                if state.status is not TxnStatus.DECIDED
            ]

    def write_decision(self, state: TxnState, outcome: Outcome, epoch: int) -> tuple[dict, bool]:
        record, created = self.decisions.write_if_absent(state.txn_id, outcome, epoch)
        with self._lock:
            state.status = TxnStatus.DECIDED
            state.outcome = outcome
        return record, created


class Coordinator:
    """某一 epoch 上的事务协调者。"""

    def __init__(
        self,
        replica_id: int,
        quorum: CoordinatorQuorum,
        participants: list[Participant],
        *,
        max_workers: int = 8,
    ) -> None:
        self.replica_id = replica_id
        self.quorum = quorum
        self.participants = {p.name: p for p in participants}
        self._max_workers = max_workers

    def _check_leadership(self) -> int:
        epoch = self.quorum.epoch()
        if self.quorum.leader_id() != self.replica_id:
            raise FenceError(f"replica {self.replica_id} is no longer leader at epoch {epoch}")
        return epoch

    def begin_transaction(self, txn_id: str, participant_names: list[str]) -> TxnState:
        epoch = self._check_leadership()
        return self.quorum.register(txn_id, participant_names, epoch)

    def _prepare_one(
        self, state: TxnState, participant_name: str, epoch: int
    ) -> tuple[str, bool]:
        vote = self.participants[participant_name].prepare(state.txn_id, epoch)
        self.quorum.record_vote(state.txn_id, participant_name, vote, epoch)
        return participant_name, vote

    def prepare(self, state: TxnState) -> Outcome:
        """正常路径的 prepare 阶段，返回依据确定性规则得到的裁决。"""
        epoch = self._check_leadership()
        with ThreadPoolExecutor(max_workers=self._max_workers) as pool:
            futures = [
                pool.submit(self._prepare_one, state, name, epoch)
                for name in state.participants
            ]
            for future in futures:
                future.result()
        self.quorum.mark_prepared(state.txn_id)
        return state.deterministic_outcome()

    def _apply_at_participant(
        self, participant_name: str, txn_id: str, outcome: Outcome, epoch: int
    ) -> None:
        # 参与者端按 txn_id 幂等，重复下发不会产生重复效果。
        self.participants[participant_name].decide(txn_id, outcome, epoch)

    def commit_transaction(self, state: TxnState, outcome: Outcome) -> dict:
        """先持久化裁决，再向参与者下发；崩溃后由接管者重放。"""
        epoch = self._check_leadership()
        record, _ = self.quorum.write_decision(state, outcome, epoch)
        self._dispatch_decision(state, outcome, epoch)
        return record

    def run_two_phase_commit(self, txn_id: str, participant_names: list[str]) -> Outcome:
        state = self.begin_transaction(txn_id, participant_names)
        outcome = self.prepare(state)
        self.commit_transaction(state, outcome)
        return outcome

    def _dispatch_decision(
        self, state: TxnState, outcome: Outcome, epoch: int
    ) -> None:
        with ThreadPoolExecutor(max_workers=self._max_workers) as pool:
            futures = [
                pool.submit(
                    self._apply_at_participant, name, state.txn_id, outcome, epoch
                )
                for name in state.participants
            ]
            for future in futures:
                future.result()

    def takeover(self, *, batch_workers: int | None = None) -> list[dict]:
        """接管恢复：对所有未定局事务执行确定性定局。

        步骤固定为 收集未决事务 → 按确定性规则计算唯一裁决 →
        裁决先落盘 → 带新 epoch 围栏下发，整个过程有界且可重入。
        """
        epoch = self._check_leadership()
        pending = self.quorum.undecided_transactions()
        decisions: list[dict] = []
        for state in pending:
            outcome = state.deterministic_outcome()
            record, _ = self.quorum.write_decision(state, outcome, epoch)
            decisions.append(record)
        workers = batch_workers or self._max_workers
        if pending:
            with ThreadPoolExecutor(max_workers=workers) as pool:
                futures = []
                for state in pending:
                    outcome = state.outcome
                    assert outcome is not None
                    futures.append(
                        pool.submit(self._dispatch_decision, state, outcome, epoch)
                    )
                for future in futures:
                    future.result()
        return decisions


class AdmissionClosed(Exception):
    """接管窗口期新事务被延后，调用方应稍后重试。"""


class CoordinatorGroup:
    """协调者副本组：负责检测、选举与新事务准入控制。"""

    def __init__(
        self,
        quorum: CoordinatorQuorum,
        participants: list[Participant],
        *,
        detect_ms: float = 50.0,
        election_ms: float = 20.0,
        heartbeat_ms: float = 10.0,
        max_workers: int = 8,
    ) -> None:
        self.quorum = quorum
        self.participants = participants
        self._detect_s = detect_ms / 1000.0
        self._election_s = election_ms / 1000.0
        self._heartbeat_s = heartbeat_ms / 1000.0
        self._max_workers = max_workers
        self._lock = threading.Lock()
        self._admission_open = True
        self._recovery_done = threading.Event()
        self._recovery_done.set()
        self._monitor_thread: threading.Thread | None = None
        self._stop = threading.Event()
        self._leader_alive = True
        if quorum.leader_id() is None:
            quorum.bootstrap_leader(0)
        self.last_detection_ms: float | None = None
        self.last_election_ms: float | None = None
        self.last_recovery_ms: float | None = None
        self.last_epoch: int | None = None

    def stop_monitor(self) -> None:
        self._stop.set()
        if self._monitor_thread is not None:
            self._monitor_thread.join(timeout=5.0)

    def start_heartbeat_monitor(self, on_failover) -> None:
        """后台心跳监测：领导者心跳超时后自动触发接管。"""
        self._monitor_thread = threading.Thread(
            target=self._monitor_loop, args=(on_failover,), daemon=True
        )
        self._monitor_thread.start()

    def _monitor_loop(self, on_failover) -> None:
        while not self._stop.is_set():
            time.sleep(self._heartbeat_s)
            if not self._leader_alive:
                on_failover()
                return

    def crash_leader(self) -> None:
        """模拟现任协调者崩溃：停止心跳并立即关闭准入。"""
        self._leader_alive = False
        self._admission_open = False
        self._recovery_done.clear()

    def failover(self, successor_id: int = 1) -> dict:
        """完整接管：关闭准入 → 检测 → 选举 → 确定性恢复 → 开放准入。"""
        with self._lock:
            t0 = time.perf_counter()

            # 故障检测窗口（心跳超时判定）。
            time.sleep(self._detect_s)
            t_detected = time.perf_counter()

            # 选举：单调递增 epoch，旧领导者被永久围栏。
            time.sleep(self._election_s)
            epoch = self.quorum.advance_epoch(successor_id)
            t_elected = time.perf_counter()

            successor = Coordinator(
                successor_id,
                self.quorum,
                self.participants,
                max_workers=self._max_workers,
            )
            decisions = successor.takeover()
            t_done = time.perf_counter()

            self.last_detection_ms = (t_detected - t0) * 1000.0
            self.last_election_ms = (t_elected - t_detected) * 1000.0
            self.last_recovery_ms = (t_done - t_elected) * 1000.0
            self.last_epoch = epoch
            result = {
                "epoch": epoch,
                "decisions": decisions,
                "detection_ms": self.last_detection_ms,
                "election_ms": self.last_election_ms,
                "recovery_ms": self.last_recovery_ms,
                "total_ms": (t_done - t0) * 1000.0,
            }
        # 锁外且在全部恢复工作完成后再开放准入，避免新事务读到未完成任期。
        self._admission_open = True
        self._recovery_done.set()
        return result

    def admit(self, timeout_s: float = 10.0) -> None:
        """新事务准入：接管期间阻塞等待，超时仍未开放则快速失败。"""
        if self._admission_open:
            return
        opened = self._recovery_done.wait(timeout=timeout_s)
        if not opened:
            raise AdmissionClosed("admission gate still closed after timeout")

    def admission_open(self) -> bool:
        return self._admission_open
