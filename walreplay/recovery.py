"""Recovery orchestration across scans and explicit restart checkpoints."""

from __future__ import annotations

import tempfile
from dataclasses import dataclass, field
from pathlib import Path

from .engine import ReplayEngine, ReplayStats
from .format import record_digest
from .scanner import scan_wal
from .types import Anomaly, Frame


def _conflict_anomalies(frames: list[Frame]) -> list[Anomaly]:
    groups: dict[int, list[Frame]] = {}
    for frame in frames:
        groups.setdefault(frame.record.lsn, []).append(frame)

    anomalies = []
    for lsn, items in groups.items():
        digests = {item.digest for item in items}
        if len(digests) <= 1:
            continue
        canonical = min(digests)
        losers = [item for item in items if item.digest != canonical]
        source_offset = min(item.source_offset for item in losers)
        anomalies.append(
            Anomaly(
                "conflict_duplicate",
                lsn,
                source_offset,
                lsn,
                f"{len(items)} frames share LSN {lsn} with differing payloads",
            )
        )
    return anomalies


@dataclass(slots=True)
class RecoveryResult:
    engine: ReplayEngine
    anomalies: list[Anomaly] = field(default_factory=list)
    frames: list[Frame] = field(default_factory=list)
    restart_count: int = 0
    state_digest: str = ""
    scan_bytes: int = 0

    @property
    def stats(self) -> ReplayStats:
        return self.engine.stats

    def to_dict(self) -> dict[str, object]:
        return {
            "state_digest": self.state_digest,
            "frames": len(self.frames),
            "restart_count": self.restart_count,
            "scan_bytes": self.scan_bytes,
            "stats": self.stats.to_dict(),
            "anomalies": [item.to_dict() for item in self.anomalies],
        }


def recover_wal(
    source: bytes,
    *,
    expected_lsn_range: tuple[int, int] | None = None,
    expected_lsns: set[int] | list[int] | tuple[int, ...] | None = None,
    restart_points: list[int] | tuple[int, ...] = (),
    checkpoint_dir: str | Path | None = None,
) -> RecoveryResult:
    """Recover a WAL, optionally restarting from persisted snapshots.

    ``restart_points`` count verified frames.  At each point the engine state
    and deduplication ledger are saved, the in-memory engine is discarded, and
    replay resumes from the checkpoint.
    """
    scan = scan_wal(
        source,
        expected_lsn_range=expected_lsn_range,
        expected_lsns=expected_lsns,
    )
    engine = ReplayEngine()
    anomalies = list(scan.anomalies) + _conflict_anomalies(scan.frames)
    restart_count = 0

    temporary: tempfile.TemporaryDirectory[str] | None = None
    if checkpoint_dir is None and restart_points:
        try:
            temporary = tempfile.TemporaryDirectory(prefix=".walreplay-", dir=Path.cwd())
        except OSError:
            temporary = tempfile.TemporaryDirectory(prefix="walreplay-")
        root = Path(temporary.name)
    else:
        root = Path(checkpoint_dir) if checkpoint_dir is not None else Path(".")

    points = sorted({int(point) for point in restart_points if 0 <= int(point) <= len(scan.frames)})
    next_point = 0
    for index, frame in enumerate(scan.frames, start=1):
        engine.apply(frame.record)
        if next_point < len(points) and index == points[next_point]:
            checkpoint = root / f"checkpoint-{restart_count + 1}.json"
            engine.save_checkpoint(checkpoint)
            engine = ReplayEngine.load_checkpoint(checkpoint)
            restart_count += 1
            next_point += 1

    if temporary is not None:
        temporary.cleanup()

    anomalies.sort(key=lambda item: (item.kind, item.lsn, item.source_offset or -1))
    return RecoveryResult(
        engine=engine,
        anomalies=anomalies,
        frames=scan.frames,
        restart_count=restart_count,
        state_digest=engine.state_digest(),
        scan_bytes=scan.bytes_consumed,
    )
