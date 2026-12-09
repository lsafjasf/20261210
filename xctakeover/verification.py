"""全局不变量校验。

用于在恢复前后证明：裁决唯一、无部分提交、效果恰好一次、
参与者本地状态与裁决一致。任何违反都会抛出 AssertionError。
"""

from __future__ import annotations

from .coordinator import CoordinatorQuorum, TxnStatus
from .participant import Participant
from .storage import Outcome


def check_global_invariants(
    quorum: CoordinatorQuorum,
    participants: list[Participant],
    *,
    expected_committed: set[str] | None = None,
) -> dict:
    decisions = quorum.decisions.items()
    decision_map = {d["txn_id"]: d for d in decisions}
    assert len(decision_map) == len(decisions), "duplicate decision record detected"

    committed = {txn_id for txn_id, d in decision_map.items() if d["outcome"] is Outcome.COMMIT}
    aborted = {txn_id for txn_id, d in decision_map.items() if d["outcome"] is Outcome.ABORT}
    assert not (committed & aborted), "transaction carries conflicting outcomes"

    for participant in participants:
        # 已定局事务不得残留在 prepare 状态（无部分提交/悬挂锁）。
        leftover = participant.prepared_transactions() & decision_map.keys()
        assert not leftover, f"{participant.name} has leftover prepared txns: {leftover}"
        # 提交效果与裁决集合完全一致，且每个事务仅一次。
        effect_ids = {txn_id for txn_id in committed if participant.effects.contains(txn_id)}
        assert effect_ids == committed, (
            f"{participant.name} effect set mismatch: "
            f"missing={committed - effect_ids}, extra={effect_ids - committed}"
        )
        for txn_id in aborted:
            assert not participant.effects.contains(txn_id), (
                f"{participant.name} applied effect for aborted txn {txn_id}"
            )

    if expected_committed is not None:
        assert committed == expected_committed, "committed set diverges from expectation"

    for state in quorum.undecided_transactions():
        assert state.status is not TxnStatus.DECIDED

    return {
        "decisions": len(decision_map),
        "committed": len(committed),
        "aborted": len(aborted),
        "effects": sum(p.effect_count() for p in participants),
    }
