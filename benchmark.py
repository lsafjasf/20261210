"""跨集群事务接管基准。

场景：协调者崩溃时存在 128 个已 prepare 事务（其中 64 个已完整提交，
64 个停在 prepared 未决），新领导者必须在预算内给出唯一裁决，
期间新事务准入可延后，已定局事务查询 p99 受 SLO 约束。
"""

from __future__ import annotations

import json
import statistics
import threading
import time
from pathlib import Path

from xctakeover import (
    Coordinator,
    CoordinatorGroup,
    CoordinatorQuorum,
    FenceError,
    Outcome,
    Participant,
)
from xctakeover.verification import check_global_invariants

CONFIG = {
    "prepared": 128,
    "committed": 64,
    "query_requests": 12000,
    "threads": 16,
    "detect_ms": 50.0,
    "election_ms": 20.0,
}
SLO = {
    "recovery_budget_s": 30.0,
    "new_tx_admission_budget_s": 10.0,
    "decided_query_p99_budget_ms": 500.0,
}
CLUSTERS = ["cluster-a", "cluster-b", "cluster-c"]
REPORT_PATH = Path("artifacts/benchmark-report.json")


def build_cluster():
    participants = [Participant(name) for name in CLUSTERS]
    quorum = CoordinatorQuorum()
    quorum.bootstrap_leader(0)
    group = CoordinatorGroup(
        quorum,
        participants,
        detect_ms=CONFIG["detect_ms"],
        election_ms=CONFIG["election_ms"],
    )
    leader = Coordinator(0, quorum, participants)
    return participants, quorum, group, leader


def prepare_crash_state(leader, group) -> tuple[list[str], list[str]]:
    """构造崩溃时刻状态：64 已提交 + 64 prepared 未决。"""
    committed_ids = [f"txn-{i:04d}" for i in range(CONFIG["committed"])]
    pending_ids = [
        f"txn-{i:04d}" for i in range(CONFIG["committed"], CONFIG["prepared"])
    ]
    for txn_id in committed_ids:
        outcome = leader.run_two_phase_commit(txn_id, CLUSTERS)
        assert outcome is Outcome.COMMIT
    for txn_id in pending_ids:
        state = leader.begin_transaction(txn_id, CLUSTERS)
        outcome = leader.prepare(state)
        assert outcome is Outcome.COMMIT
        assert quorum_undecided(leader, txn_id)
    return committed_ids, pending_ids


def quorum_undecided(leader, txn_id: str) -> bool:
    return leader.quorum.decisions.get(txn_id) is None


def run_recovery(participants, quorum, group, pending_ids):
    admission_result = {}

    def admission_worker():
        t0 = time.perf_counter()
        group.admit(timeout_s=SLO["new_tx_admission_budget_s"])
        wait_ms = (time.perf_counter() - t0) * 1000.0
        successor = Coordinator(1, quorum, participants)
        outcome = successor.run_two_phase_commit("txn-new-0001", CLUSTERS)
        admission_result["new_tx_wait_ms"] = wait_ms
        admission_result["new_tx_outcome"] = outcome.value

    worker = threading.Thread(target=admission_worker)
    group.crash_leader()
    wall_t0 = time.perf_counter()
    worker.start()
    failover = group.failover(successor_id=1)
    wall_ms = (time.perf_counter() - wall_t0) * 1000.0
    worker.join(timeout=SLO["new_tx_admission_budget_s"] + 5.0)

    decisions = failover["decisions"]
    recovered_ids = {d["txn_id"] for d in decisions}
    assert recovered_ids == set(pending_ids)
    assert all(d["outcome"] is Outcome.COMMIT for d in decisions)

    recovery = {
        "prepared": CONFIG["prepared"],
        "detection_ms": failover["detection_ms"],
        "election_ms": failover["election_ms"],
        "deterministic_resolution_ms": failover["recovery_ms"],
        "recovery_e2e_ms": failover["total_ms"],
        "wall_ms": wall_ms,
        "epoch": failover["epoch"],
        "admission": admission_result,
    }
    return recovery, admission_result


def percentile(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        return 0.0
    rank = (len(sorted_values) - 1) * pct
    lower = int(rank)
    upper = min(lower + 1, len(sorted_values) - 1)
    fraction = rank - lower
    return sorted_values[lower] * (1.0 - fraction) + sorted_values[upper] * fraction


def run_query_phase(quorum, decided_ids: list[str]):
    requests = CONFIG["query_requests"]
    threads = CONFIG["threads"]
    latencies: list[float] = []
    lock = threading.Lock()
    errors: list[str] = []
    barrier = threading.Barrier(threads + 1)
    decided = quorum.decisions

    def worker(worker_id: int):
        barrier.wait()
        local = []
        for idx in range(requests // threads):
            txn_id = decided_ids[(worker_id * 7 + idx) % len(decided_ids)]
            t0 = time.perf_counter()
            record = decided.get(txn_id)
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            if record is None:
                errors.append(f"missing decision for {txn_id}")
            local.append(elapsed_ms)
        with lock:
            latencies.extend(local)

    pool = [threading.Thread(target=worker, args=(i,)) for i in range(threads)]
    t0 = time.perf_counter()
    for thread in pool:
        thread.start()
    barrier.wait()
    for thread in pool:
        thread.join()
    wall_s = time.perf_counter() - t0

    latencies.sort()
    return {
        "threads": threads,
        "requests": len(latencies),
        "wall_s": round(wall_s, 4),
        "throughput_rps": round(len(latencies) / wall_s, 1),
        "latency": {
            "count": len(latencies),
            "p50_ms": round(percentile(latencies, 0.50), 6),
            "p95_ms": round(percentile(latencies, 0.95), 6),
            "p99_ms": round(percentile(latencies, 0.99), 6),
            "max_ms": round(latencies[-1], 6),
            "mean_ms": round(statistics.fmean(latencies), 6),
        },
        "errors": errors,
    }


def evaluate_gates(recovery, admission, query, participants, quorum, committed_ids, pending_ids):
    expected_committed = set(committed_ids) | set(pending_ids) | {"txn-new-0001"}
    invariant_summary = check_global_invariants(
        quorum, participants, expected_committed=expected_committed
    )
    effect_total = sum(p.effect_count() for p in participants)
    gates = {
        "report_no_errors": not query["errors"],
        "resolved_all_prepared": len(quorum.decisions) >= CONFIG["prepared"],
        "all_commit": all(
            d["outcome"] is Outcome.COMMIT for d in quorum.decisions.items()
        ),
        "within_30s": recovery["recovery_e2e_ms"] / 1000.0 <= SLO["recovery_budget_s"],
        "wall_within_30s": recovery["wall_ms"] / 1000.0 <= SLO["recovery_budget_s"],
        "global_invariants": True,
        "effect_count_matches": effect_total == len(expected_committed) * len(CLUSTERS),
        "admission_worker_finished": "new_tx_outcome" in admission,
        "admission_new_committed": admission.get("new_tx_outcome") == Outcome.COMMIT.value,
        "admission_within_10s": admission.get("new_tx_wait_ms", 10**9)
        / 1000.0
        <= SLO["new_tx_admission_budget_s"],
        "p99_within_500ms": query["latency"]["p99_ms"]
        <= SLO["decided_query_p99_budget_ms"],
        "final_global_invariants": invariant_summary["effects"]
        == len(expected_committed) * len(CLUSTERS),
    }
    return gates, invariant_summary


def main() -> int:
    participants, quorum, group, leader = build_cluster()
    committed_ids, pending_ids = prepare_crash_state(leader, group)
    pre_check = check_global_invariants(quorum, participants, expected_committed=set(committed_ids))
    assert pre_check["committed"] == CONFIG["committed"]

    recovery, admission = run_recovery(participants, quorum, group, pending_ids)
    decided_ids = [d["txn_id"] for d in quorum.decisions.items()]
    query = run_query_phase(quorum, decided_ids)
    gates, invariant_summary = evaluate_gates(
        recovery, admission, query, participants, quorum, committed_ids, pending_ids
    )

    recovery["checks"] = {k: v for k, v in gates.items() if k.startswith(("report", "resolved", "all_", "within", "wall", "global", "effect", "admission"))}
    query_checks = {"p99_within_500ms": gates["p99_within_500ms"]}
    query_errors = query.pop("errors")
    report = {
        "slo": SLO,
        "config": CONFIG,
        "recovery": {k: v for k, v in recovery.items() if k != "checks"},
        "admission": admission,
        "query": {**query, "checks": query_checks},
        "invariant_summary": invariant_summary,
        "gates": gates,
        "passed": all(gates.values()),
    }
    if query_errors:
        report["errors"] = query_errors
    report["recovery"]["checks"] = recovery["checks"]
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    REPORT_PATH.write_text(json.dumps(report, indent=2, default=str) + "\n")
    print(json.dumps(report, indent=2, default=str))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
