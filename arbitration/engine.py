"""Conflict-arbitration engine.

Groups concurrent cross-cluster writes for the same business key into
a conflict case, arbitrates exactly one explainable winner per case,
and applies the winning effect exactly once.

Guarantees:
  * Idempotent admission: the same write_id with the same payload is
    admitted once; retries return the original admission. The same
    write_id with a different payload is rejected.
  * Exactly one decision and one applied effect per case, even under
    duplicate confirm calls or concurrent confirm/submit races.
  * Confirmed cases are sealed: late writes to the same case are
    rejected and the confirmed result is never silently rewritten.
    A new round (higher revision) opens a new case and keeps the old
    decision untouched.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional

from .policy import Candidate, Decision, arbitrate, payload_fingerprint

MAX_CONFIRMATION_DELAY_MS = 10_000


class DuplicateWriteIdError(ValueError):
    """Same write_id submitted with a different payload."""


class CaseSealedError(ValueError):
    """Write arrived for an already-confirmed (sealed) case."""


class CaseNotFoundError(KeyError):
    """Referenced case does not exist."""


def _default_clock_ms() -> int:
    return int(time.time() * 1000)


@dataclass(frozen=True)
class Admission:
    case_id: str
    write_id: str
    accepted: bool
    duplicate: bool
    candidate_count: int


class _Case:
    __slots__ = ("case_id", "business_key", "revision", "candidates", "first_submit_ms", "decision", "effect_applied")

    def __init__(self, case_id: str, business_key: str, revision: int, first_submit_ms: int) -> None:
        self.case_id = case_id
        self.business_key = business_key
        self.revision = revision
        self.candidates: List[Candidate] = []
        self.first_submit_ms = first_submit_ms
        self.decision: Optional[Decision] = None
        self.effect_applied = False


class ConflictArbitrationEngine:
    def __init__(
        self,
        confirmation_delay_ms: int = MAX_CONFIRMATION_DELAY_MS,
        clock: Callable[[], int] = _default_clock_ms,
        ledger: Any = None,
        effect_sink: Any = None,
    ) -> None:
        if not isinstance(confirmation_delay_ms, int) or confirmation_delay_ms <= 0:
            raise ValueError("confirmation_delay_ms must be a positive integer")
        if confirmation_delay_ms > MAX_CONFIRMATION_DELAY_MS:
            raise ValueError("confirmation_delay_ms must not exceed 10000 ms")
        self.confirmation_delay_ms = confirmation_delay_ms
        self._clock = clock
        self._ledger = ledger
        self._effects: List[dict] = effect_sink if effect_sink is not None else []
        self._lock = threading.Lock()
        self._cases: Dict[str, _Case] = {}
        self._open_case_by_key: Dict[str, str] = {}
        self._write_index: Dict[str, tuple] = {}
        self._applied_effect_ids: set = set()

    @staticmethod
    def case_id_for(business_key: str, revision: int) -> str:
        return f"{business_key}#r{revision}"

    def submit_write(
        self,
        business_key: str,
        write_id: str,
        cluster: str,
        op: str,
        payload: Any,
        causal_generation: int = 0,
        event_time_ms: int = 0,
        logical_clock: int = 0,
        revision: int = 0,
        now_ms: Optional[int] = None,
    ) -> Admission:
        candidate = Candidate(
            write_id=write_id,
            cluster=cluster,
            op=op,
            payload=payload,
            causal_generation=causal_generation,
            event_time_ms=event_time_ms,
            logical_clock=logical_clock,
        )
        fingerprint = candidate.fingerprint
        with self._lock:
            existing = self._write_index.get(write_id)
            if existing is not None:
                existing_fingerprint, existing_case_id = existing
                if existing_fingerprint != fingerprint:
                    raise DuplicateWriteIdError(
                        f"write_id {write_id!r} already admitted with a different payload"
                    )
                case = self._cases[existing_case_id]
                return Admission(existing_case_id, write_id, True, True, len(case.candidates))

            case_id = self.case_id_for(business_key, revision)
            case = self._cases.get(case_id)
            if case is not None and case.decision is not None:
                raise CaseSealedError(
                    f"case {case_id!r} is confirmed and sealed; submit with a newer revision"
                )
            if revision > 0:
                open_id = self._open_case_by_key.get(business_key)
                if open_id is not None:
                    open_case = self._cases[open_id]
                    if open_case.revision > revision:
                        raise CaseSealedError(
                            f"business key {business_key!r} already at revision {open_case.revision}"
                        )
            if case is None:
                case = _Case(case_id, business_key, revision, now_ms if now_ms is not None else self._clock())
                self._cases[case_id] = case
            self._open_case_by_key[business_key] = case_id
            case.candidates.append(candidate)
            self._write_index[write_id] = (fingerprint, case_id)
            return Admission(case_id, write_id, True, False, len(case.candidates))

    def confirm(self, case_id: str, now_ms: Optional[int] = None) -> Decision:
        with self._lock:
            case = self._cases.get(case_id)
            if case is None:
                raise CaseNotFoundError(case_id)
            if case.decision is not None:
                return case.decision
            decision = arbitrate(case.case_id, case.business_key, case.candidates)
            decision.confirmed_at_ms = now_ms if now_ms is not None else self._clock()
            case.decision = decision
            if self._ledger is not None:
                self._ledger.append_decision(decision)
            self._apply_effect_locked(case, decision)
            return decision

    def _apply_effect_locked(self, case: _Case, decision: Decision) -> None:
        effect_id = decision.decision_id
        if effect_id in self._applied_effect_ids:
            return
        self._applied_effect_ids.add(effect_id)
        case.effect_applied = True
        self._effects.append(
            {
                "effect_id": effect_id,
                "case_id": decision.case_id,
                "business_key": decision.business_key,
                "winner_write_id": decision.winner.write_id,
                "op": decision.winner.op,
                "payload": decision.winner.payload,
            }
        )
        if self._ledger is not None:
            self._ledger.append_effect(effect_id, decision.case_id)

    def get_decision(self, case_id: str) -> Decision:
        with self._lock:
            case = self._cases.get(case_id)
            if case is None:
                raise CaseNotFoundError(case_id)
            if case.decision is None:
                raise CaseNotFoundError(f"case {case_id!r} is not confirmed yet")
            return case.decision

    def case_status(self, case_id: str) -> dict:
        with self._lock:
            case = self._cases.get(case_id)
            if case is None:
                raise CaseNotFoundError(case_id)
            return {
                "case_id": case.case_id,
                "business_key": case.business_key,
                "revision": case.revision,
                "candidate_count": len(case.candidates),
                "confirmed": case.decision is not None,
                "effect_applied": case.effect_applied,
            }

    def due_cases(self, now_ms: Optional[int] = None) -> List[str]:
        now = now_ms if now_ms is not None else self._clock()
        with self._lock:
            return [
                case.case_id
                for case in self._cases.values()
                if case.decision is None and now - case.first_submit_ms >= self.confirmation_delay_ms
            ]

    def confirm_due(self, now_ms: Optional[int] = None) -> List[Decision]:
        now = now_ms if now_ms is not None else self._clock()
        return [self.confirm(case_id, now_ms=now) for case_id in self.due_cases(now)]

    def _restore_confirmed_case(self, decision: Decision, effect_applied: bool) -> None:
        with self._lock:
            if decision.case_id in self._cases:
                return
            revision = 0
            if "#r" in decision.case_id:
                try:
                    revision = int(decision.case_id.rsplit("#r", 1)[1])
                except ValueError:
                    revision = 0
            case = _Case(decision.case_id, decision.business_key, revision, 0)
            case.decision = decision
            self._cases[decision.case_id] = case
            self._open_case_by_key[decision.business_key] = decision.case_id
            for ranked in decision.ranked:
                candidate = ranked.candidate
                self._write_index[candidate.write_id] = (candidate.fingerprint, decision.case_id)
            if effect_applied:
                case.effect_applied = True
                self._applied_effect_ids.add(decision.decision_id)
            else:
                self._apply_effect_locked(case, decision)

    @property
    def effects(self) -> List[dict]:
        return self._effects

    def stats(self) -> dict:
        with self._lock:
            confirmed = sum(1 for c in self._cases.values() if c.decision is not None)
            return {
                "cases": len(self._cases),
                "confirmed_cases": confirmed,
                "admitted_writes": len(self._write_index),
                "applied_effects": len(self._applied_effect_ids),
            }
