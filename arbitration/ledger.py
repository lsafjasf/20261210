"""JSONL ledger for decision/effect durability and recovery.

Every confirmed decision and every applied effect is appended as one
JSON line. On recovery the ledger is replayed to rebuild decisions and
the set of applied effect identities, so a restarted engine never
re-applies an effect and never changes a confirmed decision.
"""

from __future__ import annotations

import json
import os
import threading
from typing import Any, Iterator

RECORD_DECISION = "decision"
RECORD_EFFECT = "effect"


class JsonlLedger:
    def __init__(self, path: str) -> None:
        self.path = path
        self._lock = threading.Lock()
        directory = os.path.dirname(os.path.abspath(path))
        os.makedirs(directory, exist_ok=True)

    def _append(self, record: dict) -> None:
        line = json.dumps(record, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        with self._lock:
            with open(self.path, "a", encoding="utf-8") as handle:
                handle.write(line + "\n")
                handle.flush()
                os.fsync(handle.fileno())

    def append_decision(self, decision: Any) -> None:
        self._append(
            {
                "type": RECORD_DECISION,
                "decision": decision.to_dict(),
                "candidate_payloads": {r.candidate.write_id: r.candidate.payload for r in decision.ranked},
            }
        )

    def append_effect(self, effect_id: str, case_id: str) -> None:
        self._append({"type": RECORD_EFFECT, "effect_id": effect_id, "case_id": case_id})

    def replay(self) -> Iterator[dict]:
        if not os.path.exists(self.path):
            return
        with open(self.path, "r", encoding="utf-8") as handle:
            for line in handle:
                line = line.strip()
                if line:
                    yield json.loads(line)


def recover_engine(engine: Any, ledger: JsonlLedger) -> dict:
    """Replay a ledger into a fresh engine.

    Confirmed decisions are restored as sealed cases with their
    original decision_hash. Effects already recorded are marked
    applied exactly once and are never re-emitted; a decision whose
    effect record is missing (crash between the two appends) has its
    effect applied exactly once during recovery.
    """
    from .policy import Candidate, Decision, RankedCandidate

    restored_decisions = 0
    restored_effects = 0
    completed_effects = 0
    decisions: dict = {}
    applied: set = set()
    for record in ledger.replay():
        if record["type"] == RECORD_DECISION:
            payload = record["decision"]
            payloads = record.get("candidate_payloads", {})
            ranked = []
            for item in payload["candidates"]:
                candidate = Candidate(
                    write_id=item["write_id"],
                    cluster=item["cluster"],
                    op=item["op"],
                    payload=payloads.get(item["write_id"]),
                    causal_generation=item["causal_generation"],
                    event_time_ms=item["event_time_ms"],
                    logical_clock=item["logical_clock"],
                )
                ranked.append(RankedCandidate(candidate=candidate, rank=item["rank"], selected=item["selected"]))
            winner = next(r for r in ranked if r.selected)
            decision = Decision(
                decision_id=payload["decision_id"],
                case_id=payload["case_id"],
                business_key=payload["business_key"],
                rule_version=payload["rule_version"],
                winner=winner.candidate,
                reason=payload["reason"],
                explanation=payload["explanation"],
                ranked=ranked,
                confirmed_at_ms=payload["confirmed_at_ms"],
            )
            decisions[decision.case_id] = decision
            restored_decisions += 1
        elif record["type"] == RECORD_EFFECT:
            applied.add(record["effect_id"])
    for decision in decisions.values():
        if decision.decision_id in applied:
            engine._restore_confirmed_case(decision, effect_applied=True)
            restored_effects += 1
        else:
            engine._restore_confirmed_case(decision, effect_applied=False)
            completed_effects += 1
    return {
        "restored_decisions": restored_decisions,
        "restored_effects": restored_effects,
        "completed_effects": completed_effects,
    }
