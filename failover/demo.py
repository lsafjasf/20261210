from __future__ import annotations

import json
from dataclasses import asdict

from .authority import DurableWriteLedger, WriteAuthority
from .controller import FailoverController
from .models import AcknowledgedWrite, ReplicaProbe


class _Clock:
    def __init__(self) -> None:
        self.value = 0.0

    def now(self) -> float:
        return self.value


class _Sleeper:
    def __init__(self, clock: _Clock) -> None:
        self.clock = clock

    def sleep(self, seconds: float) -> None:
        self.clock.value += seconds


class _Replica:
    def __init__(self, clock: _Clock) -> None:
        self.clock = clock
        self.started_at = clock.now()
        self.received_lsn = 100

    def probe(self, cluster_id: str) -> ReplicaProbe:
        elapsed = self.clock.now() - self.started_at
        applied = min(self.received_lsn, 40 + int(15 * elapsed))
        return ReplicaProbe(
            cluster_id=cluster_id,
            applied_lsn=applied,
            received_lsn=self.received_lsn,
            apply_rate_lsn_per_s=15.0,
            read_p99_ms=90.0,
            observed_at_s=self.clock.now(),
            healthy=True,
        )


def main() -> None:
    clock = _Clock()
    ledger = DurableWriteLedger()
    authority = WriteAuthority(ledger)
    authority.grant_initial("primary-a", epoch=1)
    for lsn in (10, 30, 60, 100):
        authority.acknowledge(
            AcknowledgedWrite(
                lsn=lsn,
                write_id=f"write-{lsn}",
                cluster_id="primary-a",
                epoch=1,
                acknowledged_at_s=clock.now(),
            ),
            "primary-a",
            1,
        )

    replica = _Replica(clock)
    controller = FailoverController(
        authority,
        replica.probe,
        clock=clock,
        sleeper=_Sleeper(clock),
    )
    result = controller.takeover("standby-b")
    print(
        json.dumps(
            {
                "result": asdict(result),
                "writable_cluster": authority.writable_cluster,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
