"""Deterministic conflict-arbitration policy.

The policy is a pure function of the candidate set: for the same
business key and the same set of candidate writes it always selects
the same winner, regardless of arrival order, cluster, or wall clock.

Total order (highest wins):
  1. causal_generation  -- a causally descended write beats any
     concurrent write, even one with a newer physical timestamp.
  2. event_time_ms      -- HLC physical component.
  3. logical_clock      -- HLC logical component.
  4. write_id           -- unique, canonical final tie-break.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Any, Iterable, Optional

RULE_VERSION = "cross-cluster-deterministic-v1"

OP_UPSERT = "UPSERT"
OP_DELETE = "DELETE"
VALID_OPS = (OP_UPSERT, OP_DELETE)

REASON_SINGLE_CANDIDATE = "SINGLE_CANDIDATE"
REASON_IDENTICAL_PAYLOAD = "IDENTICAL_PAYLOAD_CANONICAL"
REASON_CAUSAL_DESCENDANT = "CAUSAL_DESCENDANT"
REASON_HLC_PHYSICAL_NEWER = "HLC_PHYSICAL_NEWER"
REASON_HLC_LOGICAL_NEWER = "HLC_LOGICAL_NEWER"
REASON_WRITE_ID_TIEBREAK = "CANONICAL_WRITE_ID_TIEBREAK"


def _canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def payload_fingerprint(op: str, payload: Any) -> str:
    return hashlib.sha256(_canonical_json({"op": op, "payload": payload}).encode("utf-8")).hexdigest()


class PolicyError(ValueError):
    """Raised when a candidate or candidate set is invalid."""


@dataclass(frozen=True, slots=True)
class Candidate:
    write_id: str
    cluster: str
    op: str
    payload: Any
    causal_generation: int
    event_time_ms: int
    logical_clock: int

    def __post_init__(self) -> None:
        if not isinstance(self.write_id, str) or not self.write_id:
            raise PolicyError("write_id must be a non-empty string")
        if not isinstance(self.cluster, str) or not self.cluster:
            raise PolicyError("cluster must be a non-empty string")
        if self.op not in VALID_OPS:
            raise PolicyError(f"op must be one of {VALID_OPS}")
        for name in ("causal_generation", "event_time_ms", "logical_clock"):
            value = getattr(self, name)
            if not isinstance(value, int) or isinstance(value, bool) or value < 0:
                raise PolicyError(f"{name} must be a non-negative integer")

    @property
    def fingerprint(self) -> str:
        return payload_fingerprint(self.op, self.payload)

    @property
    def tie_key(self) -> tuple:
        return (
            self.causal_generation,
            self.event_time_ms,
            self.logical_clock,
            self.write_id,
        )


@dataclass(slots=True)
class RankedCandidate:
    candidate: Candidate
    rank: int
    selected: bool

    def to_dict(self) -> dict:
        c = self.candidate
        return {
            "write_id": c.write_id,
            "cluster": c.cluster,
            "op": c.op,
            "fingerprint": c.fingerprint,
            "rank": self.rank,
            "selected": self.selected,
            "causal_generation": c.causal_generation,
            "event_time_ms": c.event_time_ms,
            "logical_clock": c.logical_clock,
            "tie_key": {
                "causal_generation": c.causal_generation,
                "event_time_ms": c.event_time_ms,
                "logical_clock": c.logical_clock,
                "write_id": c.write_id,
            },
        }


@dataclass(slots=True)
class Decision:
    decision_id: str
    case_id: str
    business_key: str
    rule_version: str
    winner: Candidate
    reason: str
    explanation: str
    ranked: list
    confirmed_at_ms: Optional[int] = None
    decision_hash: str = field(default="", init=False)

    def __post_init__(self) -> None:
        self.decision_hash = hashlib.sha256(self._hash_material().encode("utf-8")).hexdigest()

    def _hash_material(self) -> str:
        return _canonical_json(
            {
                "decision_id": self.decision_id,
                "case_id": self.case_id,
                "business_key": self.business_key,
                "rule_version": self.rule_version,
                "winner_write_id": self.winner.write_id,
                "reason": self.reason,
                "ranked": [r.to_dict() for r in self.ranked],
            }
        )

    def to_dict(self) -> dict:
        return {
            "decision_id": self.decision_id,
            "case_id": self.case_id,
            "business_key": self.business_key,
            "rule_version": self.rule_version,
            "winner_write_id": self.winner.write_id,
            "winner_cluster": self.winner.cluster,
            "winner_op": self.winner.op,
            "winner_payload": self.winner.payload,
            "reason": self.reason,
            "explanation": self.explanation,
            "candidates": [r.to_dict() for r in self.ranked],
            "confirmed_at_ms": self.confirmed_at_ms,
            "decision_hash": self.decision_hash,
        }


def _decision_id(case_id: str) -> str:
    return "DEC-" + hashlib.sha256(case_id.encode("utf-8")).hexdigest()[:24]


def _explain(reason: str, winner: Candidate, runner_up: Optional[Candidate]) -> str:
    wid = winner.write_id
    if reason == REASON_SINGLE_CANDIDATE:
        return f"冲突窗口内仅有候选 {wid}，无竞争写入，直接当选。"
    assert runner_up is not None
    rid = runner_up.write_id
    if reason == REASON_IDENTICAL_PAYLOAD:
        return (
            f"所有候选负载完全一致（fingerprint 相同），按规范代表选定 "
            f"tie_key 最大的 {wid}，任何副本重放结果一致。"
        )
    if reason == REASON_CAUSAL_DESCENDANT:
        return (
            f"{wid} 的 causal_generation={winner.causal_generation} 高于 "
            f"{rid} 的 {runner_up.causal_generation}，因果后继优先于物理时间，因此胜出。"
        )
    if reason == REASON_HLC_PHYSICAL_NEWER:
        return (
            f"按混合逻辑时钟比较物理时间，{wid} 的 event_time_ms={winner.event_time_ms} "
            f"晚于 {rid} 的 {runner_up.event_time_ms}，因此胜出。"
        )
    if reason == REASON_HLC_LOGICAL_NEWER:
        return (
            f"物理时间相同（{winner.event_time_ms}），{wid} 的 logical_clock="
            f"{winner.logical_clock} 高于 {rid} 的 {runner_up.logical_clock}，因此胜出。"
        )
    return (
        f"因果代际与混合逻辑时钟完全相同，按唯一写标识规范序比较，"
        f"{wid} 大于 {rid}，因此胜出。"
    )


def arbitrate(case_id: str, business_key: str, candidates: Iterable[Candidate]) -> Decision:
    """Arbitrate one conflict case deterministically.

    Pure function of (case_id, business_key, candidates): the same
    inputs always yield the same decision_id, winner, reason and
    decision_hash, independent of candidate ordering.
    """
    if not isinstance(case_id, str) or not case_id:
        raise PolicyError("case_id must be a non-empty string")
    if not isinstance(business_key, str) or not business_key:
        raise PolicyError("business_key must be a non-empty string")
    candidates = list(candidates)
    if not candidates:
        raise PolicyError("at least one candidate is required")
    write_ids = [c.write_id for c in candidates]
    if len(set(write_ids)) != len(write_ids):
        raise PolicyError("candidate write_id values must be unique within a case")

    ordered = sorted(candidates, key=lambda c: c.tie_key, reverse=True)
    ranked = [RankedCandidate(candidate=c, rank=i + 1, selected=(i == 0)) for i, c in enumerate(ordered)]
    winner = ordered[0]
    runner_up = ordered[1] if len(ordered) > 1 else None

    if runner_up is None:
        reason = REASON_SINGLE_CANDIDATE
    elif len({c.fingerprint for c in ordered}) == 1:
        reason = REASON_IDENTICAL_PAYLOAD
    elif winner.causal_generation > runner_up.causal_generation:
        reason = REASON_CAUSAL_DESCENDANT
    elif winner.event_time_ms > runner_up.event_time_ms:
        reason = REASON_HLC_PHYSICAL_NEWER
    elif winner.logical_clock > runner_up.logical_clock:
        reason = REASON_HLC_LOGICAL_NEWER
    else:
        reason = REASON_WRITE_ID_TIEBREAK

    return Decision(
        decision_id=_decision_id(case_id),
        case_id=case_id,
        business_key=business_key,
        rule_version=RULE_VERSION,
        winner=winner,
        reason=reason,
        explanation=_explain(reason, winner, runner_up),
        ranked=ranked,
    )
