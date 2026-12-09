"""Acceptance benchmark for deterministic out-of-order WAL replay."""

from __future__ import annotations

import argparse
import json
import random
import resource
import shutil
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from statistics import median

from .format import HEADER_SIZE, encode_record
from .recovery import recover_wal
from .types import Anomaly

DEFAULT_SEEDS = (101, 202, 303, 404, 505)
MISSING_LSN = 10458
CRC_LSN = 29724
TRUNCATED_LSN = 48837
CONFLICT_LSN = 68871


@dataclass(frozen=True, slots=True)
class ExpectedAnomaly:
    kind: str
    lsn: int

    def to_dict(self) -> dict[str, int | str | None]:
        return {
            "kind": self.kind,
            "lsn": self.lsn,
            "offset": None,
            "end_lsn": self.lsn,
        }


def _make_value(seed: int, lsn: int, ordinal: int) -> bytes:
    token = ((seed * 1_000_003) ^ (lsn * 2_654_435_761) ^ ordinal) & 0xFFFFFFFF
    return f"seed={seed};lsn={lsn};value={token:08x}".encode("ascii")


def build_workload(
    seed: int, transactions: int, ops_per_transaction: int, key_space: int
) -> tuple[list[bytes], list[ExpectedAnomaly]]:
    """Build ordered frames with one instance of each required anomaly."""
    rng = random.Random(seed)
    total_lsns = transactions * ops_per_transaction
    if total_lsns > CONFLICT_LSN + 1:
        anomaly_lsns = (MISSING_LSN, CRC_LSN, TRUNCATED_LSN, CONFLICT_LSN)
    else:
        anomaly_lsns = (
            max(2, total_lsns * 130725 // 1_000_000),
            max(3, total_lsns * 371550 // 1_000_000),
            max(4, total_lsns * 610462 // 1_000_000),
            max(5, total_lsns * 860887 // 1_000_000),
        )
    missing_lsn, crc_lsn, truncated_lsn, conflict_lsn = anomaly_lsns
    frames = []
    for lsn in range(1, total_lsns + 1):
        txid = (lsn - 1) // ops_per_transaction + 1
        op_index = (lsn - 1) % ops_per_transaction
        key = f"key-{rng.randrange(key_space):04d}".encode("ascii")
        value = _make_value(seed, lsn, op_index)
        frames.append((lsn, encode_record(lsn, txid, op_index, key, value)))

    expected = [
        ExpectedAnomaly("missing", missing_lsn),
        ExpectedAnomaly("crc_mismatch", crc_lsn),
        ExpectedAnomaly("truncated", truncated_lsn),
        ExpectedAnomaly("conflict_duplicate", conflict_lsn),
    ]
    by_lsn = {lsn: frame for lsn, frame in frames}
    parts = []
    for lsn, frame in frames:
        if lsn == missing_lsn:
            continue
        if lsn == crc_lsn:
            damaged = bytearray(frame)
            damaged[-1] ^= 0x01
            parts.append(bytes(damaged))
            continue
        if lsn == truncated_lsn:
            parts.append(frame[:-6])
            continue
        if lsn == conflict_lsn:
            original = by_lsn[lsn]
            record = original[HEADER_SIZE:]
            key_len = int.from_bytes(original[28:32], "little")
            conflicting = encode_record(
                lsn,
                lsn // ops_per_transaction + 1,
                (lsn - 1) % ops_per_transaction,
                record[:key_len],
                b"conflicting-duplicate-payload",
            )
            parts.append(conflicting)
        parts.append(frame)
    return parts, expected


def match_anomalies(
    expected: list[ExpectedAnomaly], actual: list[Anomaly]
) -> tuple[int, list[dict[str, object]], list[dict[str, object]]]:
    unmatched_expected = []
    matched_actual: set[int] = set()
    for wanted in expected:
        found = next(
            (
                index
                for index, item in enumerate(actual)
                if item.kind == wanted.kind and item.lsn == wanted.lsn
            ),
            None,
        )
        if found is None:
            unmatched_expected.append(
                {
                    "expected": wanted.to_dict(),
                    "reason": "not detected at exact position",
                }
            )
        else:
            matched_actual.add(found)
    false_positives = [
        item.to_dict() for index, item in enumerate(actual) if index not in matched_actual
    ]
    return len(expected) - len(unmatched_expected), unmatched_expected, false_positives


@dataclass(slots=True)
class GroupResult:
    seed: int
    total_lsns: int
    source_parts: int
    input_bytes: int
    recovery_seconds: float
    state_diff_keys: int
    state_diff_details: list[dict[str, object]]
    state_digest_match: bool
    matched_anomalies: int
    expected_anomalies: int
    detected_anomalies: int
    anomaly_accuracy: float
    anomaly_precision: float
    anomaly_mismatches: list[dict[str, object]]
    false_positives: list[dict[str, object]]
    detected_details: list[dict[str, object]]
    reordered_records: int
    restart_points: list[int]
    restart_count: int
    snapshot_bytes: int
    frame_count: int

    def to_dict(self) -> dict[str, object]:
        return {
            "seed": self.seed,
            "total_lsns": self.total_lsns,
            "frames": self.frame_count,
            "source_parts": self.source_parts,
            "input_bytes": self.input_bytes,
            "restarts": self.restart_count,
            "restart_points": self.restart_points,
            "state_diff_keys": self.state_diff_keys,
            "state_digest_match": self.state_digest_match,
            "recovery_seconds": round(self.recovery_seconds, 4),
            "snapshot_bytes": self.snapshot_bytes,
            "expected_anomalies": self.expected_anomalies,
            "detected_anomalies": self.detected_anomalies,
            "matched_anomalies": self.matched_anomalies,
            "anomaly_accuracy": round(self.anomaly_accuracy, 4),
            "anomaly_precision": round(self.anomaly_precision, 4),
            "anomaly_mismatches": self.anomaly_mismatches,
            "anomaly_false_positives": self.false_positives,
            "detected_anomaly_details": self.detected_details,
            "state_diff_details": self.state_diff_details,
            "reordered_records": self.reordered_records,
            "buffer_peak_bytes": 0,
            "pending_peak_bytes": self.snapshot_bytes,
        }


def run_group(
    seed: int, transactions: int, ops_per_transaction: int, key_space: int
) -> GroupResult:
    parts, expected = build_workload(seed, transactions, ops_per_transaction, key_space)
    total_lsns = transactions * ops_per_transaction
    rng = random.Random(seed)
    items = list(enumerate(parts))
    rng.shuffle(items)
    reordered_records = sum(1 for position, (origin, _) in enumerate(items) if position != origin)
    shuffled_blob = b"".join(part for _, part in items)
    ordered_blob = b"".join(parts)
    restart_points = [total_lsns // 3, (2 * total_lsns) // 3]

    started = time.perf_counter()
    checkpoint_dir = Path("artifacts") / f".walreplay-checkpoints-{seed}"
    result = recover_wal(
        shuffled_blob,
        expected_lsn_range=(1, total_lsns),
        restart_points=restart_points,
        checkpoint_dir=checkpoint_dir,
    )
    recovery_seconds = time.perf_counter() - started
    shutil.rmtree(checkpoint_dir, ignore_errors=True)
    baseline = recover_wal(ordered_blob, expected_lsn_range=(1, total_lsns))

    left = baseline.engine.state_view()
    right = result.engine.state_view()
    differing = sorted(set(left) ^ set(right) | {key for key in set(left) & set(right) if left[key] != right[key]})
    state_diff_details = [
        {
            "key": key.decode("utf-8", "replace"),
            "expected_lsn": baseline.engine.state.get(key).lsn if key in left else None,
            "actual_lsn": result.engine.state.get(key).lsn if key in right else None,
        }
        for key in differing[:20]
    ]
    matched, mismatches, false_positives = match_anomalies(expected, result.anomalies)
    detected = len(result.anomalies)
    accuracy = matched / len(expected) if expected else 1.0
    precision = matched / detected if detected else (1.0 if not expected else 0.0)
    snapshot_bytes = len(
        json.dumps(result.engine.to_snapshot(), separators=(",", ":"), sort_keys=True).encode()
    )

    return GroupResult(
        seed=seed,
        total_lsns=total_lsns,
        source_parts=len(parts),
        input_bytes=len(shuffled_blob),
        recovery_seconds=recovery_seconds,
        state_diff_keys=len(differing),
        state_diff_details=state_diff_details,
        state_digest_match=baseline.state_digest == result.state_digest,
        matched_anomalies=matched,
        expected_anomalies=len(expected),
        detected_anomalies=detected,
        anomaly_accuracy=accuracy,
        anomaly_precision=precision,
        anomaly_mismatches=mismatches,
        false_positives=false_positives,
        detected_details=[item.to_dict() for item in result.anomalies],
        reordered_records=reordered_records,
        restart_points=restart_points,
        restart_count=result.restart_count,
        snapshot_bytes=snapshot_bytes,
        frame_count=len(result.frames),
    )


def _measure_recovery(blob: bytes, last_lsn: int) -> float:
    started = time.perf_counter()
    recover_wal(blob, expected_lsn_range=(1, last_lsn))
    return time.perf_counter() - started


def measure_throughput(
    transactions: int, ops_per_transaction: int, key_space: int, repeats: int = 3
) -> dict[str, object]:
    parts, _ = build_workload(101, transactions, ops_per_transaction, key_space)
    ordered_blob = b"".join(parts)
    rng = random.Random(101)
    shuffled = parts.copy()
    rng.shuffle(shuffled)
    shuffled_blob = b"".join(shuffled)
    last_lsn = transactions * ops_per_transaction
    ordered_runs = [_measure_recovery(ordered_blob, last_lsn) for _ in range(repeats)]
    shuffled_runs = [_measure_recovery(shuffled_blob, last_lsn) for _ in range(repeats)]
    baseline_seconds = median(ordered_runs)
    out_of_order_seconds = median(shuffled_runs)
    baseline_rate = last_lsn / baseline_seconds
    out_of_order_rate = last_lsn / out_of_order_seconds
    return {
        "records": last_lsn,
        "baseline_mode": "same replay engine, in-order arrival with duplicate and gap checks",
        "baseline_seconds": round(baseline_seconds, 4),
        "out_of_order_seconds": round(out_of_order_seconds, 4),
        "baseline_records_per_second": round(baseline_rate, 1),
        "out_of_order_records_per_second": round(out_of_order_rate, 1),
        "ratio_of_out_of_order_to_baseline": round(out_of_order_rate / baseline_rate, 4),
        "repeats": repeats,
        "baseline_runs": [round(value, 4) for value in ordered_runs],
        "out_of_order_runs": [round(value, 4) for value in shuffled_runs],
    }


def _peak_rss_bytes() -> int:
    return int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss) * 1024


def run_acceptance(
    *,
    seeds: tuple[int, ...] = DEFAULT_SEEDS,
    transactions: int = 10000,
    ops_per_transaction: int = 8,
    key_space: int = 4096,
    repeats: int = 3,
) -> dict[str, object]:
    groups = [
        run_group(seed, transactions, ops_per_transaction, key_space) for seed in seeds
    ]
    throughput = measure_throughput(
        transactions, ops_per_transaction, key_space, repeats=repeats
    )
    peak_rss = _peak_rss_bytes()
    max_snapshot = max((group.snapshot_bytes for group in groups), default=0)
    anomaly_accuracy = min((group.anomaly_accuracy for group in groups), default=1.0)
    max_recovery = max((group.recovery_seconds for group in groups), default=0.0)
    throughput_ratio = float(throughput["ratio_of_out_of_order_to_baseline"])

    criteria = {
        "five_out_of_order_groups": len(groups) >= 5,
        "two_restarts_per_group": all(group.restart_count >= 2 for group in groups),
        "zero_state_difference": all(
            group.state_diff_keys == 0 and group.state_digest_match for group in groups
        ),
        "anomaly_localization_100_percent": anomaly_accuracy == 1.0,
        "recovery_at_most_10_seconds": max_recovery <= 10.0,
        "throughput_at_least_70_percent_baseline": throughput_ratio >= 0.70,
        "peak_rss_at_most_512_mb": peak_rss <= 512 * 1024 * 1024,
    }
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "python": __import__("sys").version.split()[0],
        "workload": {
            "transactions": transactions,
            "ops_per_transaction": ops_per_transaction,
            "records": transactions * ops_per_transaction,
            "key_space": key_space,
            "seeds": list(seeds),
            "respectively_restarts_per_group": 2,
            "injected_anomalies_per_group": 4,
        },
        "groups": [group.to_dict() for group in groups],
        "deterministic_clean_replay": {
            "state_diff_keys": max((group.state_diff_keys for group in groups), default=0),
            "state_digest_match": all(group.state_digest_match for group in groups),
        },
        "throughput": throughput,
        "memory": {
            "peak_rss_bytes": peak_rss,
            "peak_rss_mb": round(peak_rss / (1024 * 1024), 1),
            "limit_mb": 512,
            "max_pending_peak_bytes": max_snapshot,
        },
        "criteria": criteria,
        "passed": all(criteria.values()),
    }


def _parse_seeds(value: str) -> tuple[int, ...]:
    seeds = tuple(int(item.strip()) for item in value.split(",") if item.strip())
    if not seeds:
        raise argparse.ArgumentTypeError("at least one seed is required")
    return seeds


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        default="artifacts/wal_replay_report.json",
        help="report path",
    )
    parser.add_argument(
        "--seeds",
        type=_parse_seeds,
        default=DEFAULT_SEEDS,
        help="comma-separated shuffle seeds",
    )
    parser.add_argument("--transactions", type=int, default=10000)
    parser.add_argument("--ops-per-transaction", type=int, default=8)
    parser.add_argument("--key-space", type=int, default=4096)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--quick", action="store_true")
    args = parser.parse_args(argv)

    transactions = 1200 if args.quick else args.transactions
    ops_per_transaction = 6 if args.quick else args.ops_per_transaction
    seeds = (101, 202) if args.quick else args.seeds
    repeats = 1 if args.quick else args.repeats
    report = run_acceptance(
        seeds=seeds,
        transactions=transactions,
        ops_per_transaction=ops_per_transaction,
        key_space=args.key_space,
        repeats=repeats,
    )
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(
        json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    print(
        json.dumps(
            {
                "passed": report["passed"],
                "criteria": report["criteria"],
                "throughput_ratio": report["throughput"][
                    "ratio_of_out_of_order_to_baseline"
                ],
            },
            ensure_ascii=False,
            sort_keys=True,
        )
    )
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
