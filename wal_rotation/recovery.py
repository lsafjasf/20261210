"""Crash recovery and ordered replay for a segment directory."""

from __future__ import annotations
import os
from dataclasses import dataclass, field
from typing import Optional

from .frame import DEFAULT_MAX_PAYLOAD, Record, scan_segment
from .segment import discover_segment_ids, segment_path


@dataclass
class RecoveryReport:
    root: str
    records: list[Record] = field(default_factory=list)
    segment_ids: list[int] = field(default_factory=list)
    scans: list[object] = field(default_factory=list)
    next_lsn: int = 1
    truncated_bytes: int = 0
    errors: list[str] = field(default_factory=list)
    repaired: bool = False

    @property
    def ok(self) -> bool:
        return not self.errors

    @property
    def record_count(self) -> int:
        return len(self.records)

    def lsn_sequence_ok(self) -> bool:
        return [record.lsn for record in self.records] == list(
            range(1, len(self.records) + 1)
        )


def recover_root(
    root: str,
    *,
    repair_torn: bool = True,
    max_payload: int = DEFAULT_MAX_PAYLOAD,
) -> RecoveryReport:
    """Recover the committed prefix across all segment generations.

    Segment files are ordered by monotonic segment id. Each frame carries an
    LSN; the recovered stream is accepted only when LSNs are exactly contiguous.
    Torn tails are truncated in place. Hard checksum or chain errors are
    reported rather than hidden.
    """
    report = RecoveryReport(root=root)
    report.segment_ids = discover_segment_ids(root)
    expected_lsn = 1

    for segment_id in report.segment_ids:
        path = segment_path(root, segment_id)
        scan = scan_segment(path, max_payload=max_payload)
        report.scans.append(scan)

        if scan.segment_id != segment_id:
            report.errors.append(
                f"{path}: header segment id {scan.segment_id} != file id {segment_id}"
            )
            break

        if scan.is_torn_tail and repair_torn and scan.repaired_bytes:
            try:
                os.truncate(path, scan.valid_end)
                report.truncated_bytes += scan.repaired_bytes
                report.repaired = True
            except OSError as exc:
                report.errors.append(f"{path}: cannot truncate torn tail: {exc}")
                break

        if scan.is_corrupt:
            report.errors.append(
                f"{path}: untrusted segment at byte {scan.valid_end}: "
                f"{scan.stop_reason}"
            )
            break

        for record in scan.records:
            if record.lsn != expected_lsn:
                report.errors.append(
                    f"{path}: LSN order broken at segment {segment_id}, "
                    f"offset {record.offset}: expected {expected_lsn}, got {record.lsn}"
                )
                break
            if record.segment_id != segment_id:
                report.errors.append(
                    f"{path}: frame segment id {record.segment_id} "
                    f"does not match {segment_id}"
                )
                break
            report.records.append(record)
            expected_lsn += 1

        if report.errors:
            break

    report.next_lsn = expected_lsn
    return report


def latest_record_lsn(report: RecoveryReport) -> int:
    return report.records[-1].lsn if report.records else 0
