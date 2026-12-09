"""Fault injection for deterministic crash-recovery experiments."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Optional

from .processor import SimulatedPowerLoss

CRASH_EXIT_CODE = 87


@dataclass
class CrashPlan:
    """Crash once at ``point``, optionally restricted to one group."""

    point: Optional[str] = None
    group_id: Optional[int] = None
    exit_process: bool = False
    crashed: bool = False
    events: list[str] = field(default_factory=list)

    def maybe_crash(self, point: str, group_id: Optional[int] = None) -> None:
        self.events.append(f"{point}:{group_id if group_id is not None else '-'}")
        if self.crashed or self.point != point:
            return
        if self.group_id is not None and group_id != self.group_id:
            return
        self.crashed = True
        if self.exit_process:
            import sys

            print(
                f"[fault-injection] simulated power loss at {point} "
                f"group={group_id}",
                file=sys.stderr,
                flush=True,
            )
            os._exit(CRASH_EXIT_CODE)
        raise SimulatedPowerLoss(f"simulated power loss at {point}")


CRASH_POINTS = (
    "group_begin",
    "validate_start",
    "validate_checkpointed",
    "deliver_effects_committed",
    "deliver_checkpointed",
    "publish_effects_committed",
    "publish_checkpointed",
    "group_committed",
)
