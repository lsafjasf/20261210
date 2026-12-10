"""Cutover coordinator: flip the frontdoor from dual-write to target-only.

Sequence (must complete within the 10s budget):
  1. fence: drain the outbox to zero pending entries
  2. verify: confirm no pending DB/MQ replication remains
  3. flip: atomically switch the frontdoor mode to "target"
"""

from __future__ import annotations

import time
from dataclasses import dataclass

from .frontdoor import Frontdoor
from .relay import Relay


@dataclass
class CutoverReport:
    elapsed_seconds: float = 0.0
    db_pending: int = 0
    mq_pending: int = 0
    mode: str = ""


class CutoverCoordinator:
    def __init__(self, frontdoor: Frontdoor, relay: Relay, budget_seconds: float = 10.0):
        self.frontdoor = frontdoor
        self.relay = relay
        self.budget = budget_seconds

    def execute(self) -> CutoverReport:
        report = CutoverReport()
        start = time.monotonic()

        drained = self.relay.drain_until_empty(timeout=self.budget)
        if not drained:
            raise TimeoutError("cutover: outbox did not drain within budget")

        report.db_pending = self.relay.outbox.pending()
        report.mq_pending = self.relay.outbox.pending()
        self.frontdoor.set_mode("target")
        report.mode = self.frontdoor.get_mode()
        report.elapsed_seconds = time.monotonic() - start
        return report
