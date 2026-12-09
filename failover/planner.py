from __future__ import annotations

from .models import (
    FailoverConfig,
    NoSafeWindow,
    ReplicaProbe,
    SafeWindow,
)


class SafeWindowPlanner:
    """Choose a replication target whose catch-up fits the write freeze.

    The only admissible target is the acknowledged write high watermark. We
    never promote to an older LSN, because that would knowingly lose writes
    already reported as committed. If the standby cannot reach that LSN
    within the configured rejection window, the planner fails closed.
    """

    def __init__(self, config: FailoverConfig) -> None:
        self._config = config

    def plan(
        self,
        probe: ReplicaProbe,
        target_lsn: int,
        freeze_at_s: float,
        takeover_started_at_s: float,
    ) -> SafeWindow:
        write_deadline = freeze_at_s + self._config.write_reject_budget_s
        takeover_deadline = (
            takeover_started_at_s + self._config.takeover_budget_s
        )
        now = probe.observed_at_s

        if not probe.healthy:
            raise NoSafeWindow("standby replication health check failed")
        if now >= write_deadline:
            raise NoSafeWindow("write rejection window is already exhausted")
        if now >= takeover_deadline:
            raise NoSafeWindow("takeover deadline is already exhausted")
        if target_lsn > probe.received_lsn:
            missing = target_lsn - probe.received_lsn
            raise NoSafeWindow(
                f"standby has not received {missing} LSNs at the acknowledged "
                "write high watermark"
            )

        lag_lsn = max(0, target_lsn - probe.applied_lsn)
        if lag_lsn == 0:
            estimated_catchup_s = 0.0
        else:
            if probe.apply_rate_lsn_per_s <= 0:
                raise NoSafeWindow(
                    "standby reports lag but no positive replay throughput"
                )
            raw_catchup_s = lag_lsn / probe.apply_rate_lsn_per_s
            estimated_catchup_s = raw_catchup_s * (
                1.0 + self._config.catchup_headroom_ratio
            )

        required_s = estimated_catchup_s + self._config.promotion_reserve_s
        if now + required_s > write_deadline:
            raise NoSafeWindow(
                f"estimated catch-up {required_s:.3f}s exceeds the remaining "
                f"write rejection window {write_deadline - now:.3f}s"
            )
        if now + required_s > takeover_deadline:
            raise NoSafeWindow(
                f"estimated takeover {required_s:.3f}s exceeds the remaining "
                f"takeover budget {takeover_deadline - now:.3f}s"
            )

        return SafeWindow(
            target_lsn=target_lsn,
            applied_lsn=probe.applied_lsn,
            received_lsn=probe.received_lsn,
            lag_lsn=lag_lsn,
            estimated_catchup_s=estimated_catchup_s,
            write_deadline_at_s=write_deadline,
            takeover_deadline_at_s=takeover_deadline,
        )
