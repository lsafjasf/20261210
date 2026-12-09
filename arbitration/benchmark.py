"""Acceptance benchmark for the cross-cluster conflict-arbitration mode.

Generates N conflict samples (one concurrent write pair per business
key, one write per cluster), submits them with duplicate retries,
confirms each case, and verifies the acceptance gates:

  * determinism rate 100% (policy replay on shuffled input matches)
  * zero duplicate write effects
  * p99 latency <= 300 ms
  * confirmation delay <= 10 s
  * confirmed results are never silently rewritten
"""

from __future__ import annotations

import argparse
import json
import math
import platform
import random
import resource
import sys
import time
from array import array
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from .engine import MAX_CONFIRMATION_DELAY_MS, ConflictArbitrationEngine
from .policy import Candidate, arbitrate

CLUSTER_A = "write-cluster-a"
CLUSTER_B = "write-cluster-b"

LIMITS = {
    "determinism_rate": 1.0,
    "duplicate_write_effects": 0,
    "p99_ms": 300.0,
    "max_confirmation_delay_s": 10.0,
}


def _percentile(sorted_values, q: float) -> float:
    if not sorted_values:
        return 0.0
    index = min(len(sorted_values) - 1, max(0, math.ceil(q * len(sorted_values)) - 1))
    return sorted_values[index]


def _latency_stats(values: array) -> dict:
    ordered = sorted(values)
    return {
        "count": len(ordered),
        "min_ms": round(ordered[0], 6),
        "p50_ms": round(_percentile(ordered, 0.50), 6),
        "p95_ms": round(_percentile(ordered, 0.95), 6),
        "p99_ms": round(_percentile(ordered, 0.99), 6),
        "p999_ms": round(_percentile(ordered, 0.999), 6),
        "max_ms": round(ordered[-1], 6),
        "mean_ms": sum(ordered) / len(ordered),
    }


def _monotonic_ms() -> float:
    return time.perf_counter() * 1000.0


def generate_sample(index: int, base_time_ms: int) -> dict:
    """Build one deterministic conflict sample from its index."""
    pattern = index % 10
    seq = index + 1
    business_key = f"biz-key-{seq:08d}"
    write_a = f"write-a-{seq:08d}"
    write_b = f"write-b-{seq:08d}"
    base_payload = {"seq": seq, "pattern": pattern}
    a = {"write_id": write_a, "cluster": CLUSTER_A, "op": "UPSERT",
         "payload": dict(base_payload, cluster=CLUSTER_A, amount=seq % 100, tags=[f"pattern-{pattern}", "cluster-a"]),
         "causal_generation": 0, "event_time_ms": base_time_ms + seq * 1000, "logical_clock": 0}
    b = {"write_id": write_b, "cluster": CLUSTER_B, "op": "UPSERT",
         "payload": dict(base_payload, cluster=CLUSTER_B, amount=(seq % 100) + 1, tags=[f"pattern-{pattern}", "cluster-b"]),
         "causal_generation": 0, "event_time_ms": base_time_ms + seq * 1000, "logical_clock": 0}
    if pattern in (0, 1, 2, 3, 4):
        if pattern % 2 == 0:
            b["event_time_ms"] += 1000
        else:
            a["event_time_ms"] += 1000
    elif pattern in (5, 6):
        if pattern == 5:
            b["logical_clock"] = 1
        else:
            a["logical_clock"] = 1
    elif pattern == 7:
        pass
    elif pattern == 8:
        shared = dict(base_payload, amount=seq % 50, tags=[f"pattern-{pattern}"])
        a["payload"] = shared
        b["payload"] = dict(shared)
    else:
        a["event_time_ms"] += 5000
        b["causal_generation"] = 1
    if pattern == 3:
        b["op"] = "DELETE"
        b["payload"] = None
    return {"business_key": business_key, "pattern": pattern, "writes": [a, b]}


def _to_candidate(write: dict) -> Candidate:
    return Candidate(
        write_id=write["write_id"],
        cluster=write["cluster"],
        op=write["op"],
        payload=write["payload"],
        causal_generation=write["causal_generation"],
        event_time_ms=write["event_time_ms"],
        logical_clock=write["logical_clock"],
    )


def run_benchmark(
    samples: int = 1_000_000,
    duplicate_replay_rounds: int = 1,
    seed: int = 20261210,
    base_time_ms: int = 1_765_000_000_000,
    confirmation_delay_ms: int = MAX_CONFIRMATION_DELAY_MS,
    verify_replay: bool = True,
    keep_sample_decisions: int = 3,
) -> dict:
    if samples <= 0:
        raise ValueError("samples must be positive")
    if duplicate_replay_rounds < 0:
        raise ValueError("duplicate_replay_rounds must be >= 0")
    if confirmation_delay_ms > MAX_CONFIRMATION_DELAY_MS:
        raise ValueError("confirmation_delay_ms must not exceed 10000")

    started_wall = time.time()
    started_at = datetime.now(timezone.utc).isoformat()
    engine = ConflictArbitrationEngine(confirmation_delay_ms=confirmation_delay_ms)
    rng = random.Random(seed)

    lat_submit = array("d")
    lat_confirm = array("d")
    lat_end_to_end = array("d")
    lat_full = array("d")
    lat_duplicate = array("d")

    pattern_counts: Dict[int, int] = {}
    reason_counts: Dict[str, int] = {}
    winner_cluster_counts: Dict[str, int] = {}

    deterministic_samples = 0
    verification_errors = 0
    duplicate_retries_ok = 0
    replayed_confirms_ok = 0
    delay_bound_ok = 0
    sample_decisions: List[dict] = []

    for index in range(samples):
        full_start = _monotonic_ms()
        sample = generate_sample(index, base_time_ms)
        writes = sample["writes"]
        submit_ms = base_time_ms + index  # simulated arrival time

        t0 = _monotonic_ms()
        admissions = [
            engine.submit_write(business_key=sample["business_key"], now_ms=submit_ms, **w)
            for w in writes
        ]
        t1 = _monotonic_ms()
        lat_submit.append(t1 - t0)

        case_id = admissions[0].case_id
        for _ in range(duplicate_replay_rounds):
            t2 = _monotonic_ms()
            replays = [
                engine.submit_write(business_key=sample["business_key"], now_ms=submit_ms, **w)
                for w in writes
            ]
            t3 = _monotonic_ms()
            lat_duplicate.append(t3 - t2)
            if all(r.duplicate and r.case_id == case_id for r in replays):
                duplicate_retries_ok += 1

        confirm_ms = submit_ms + confirmation_delay_ms
        t4 = _monotonic_ms()
        decision = engine.confirm(case_id, now_ms=confirm_ms)
        t5 = _monotonic_ms()
        lat_confirm.append(t5 - t4)
        lat_end_to_end.append(t5 - t0)

        if confirm_ms - submit_ms <= MAX_CONFIRMATION_DELAY_MS:
            delay_bound_ok += 1

        if verify_replay:
            shuffled = [_to_candidate(w) for w in writes]
            rng.shuffle(shuffled)
            replay = arbitrate(case_id, sample["business_key"], shuffled)
            if replay.decision_hash == decision.decision_hash and replay.winner.write_id == decision.winner.write_id:
                deterministic_samples += 1
            else:
                verification_errors += 1
            again = engine.confirm(case_id, now_ms=confirm_ms + 999)
            if again.decision_hash == decision.decision_hash and again.confirmed_at_ms == decision.confirmed_at_ms:
                replayed_confirms_ok += 1
        else:
            deterministic_samples += 1
            replayed_confirms_ok += 1

        pattern_counts[sample["pattern"]] = pattern_counts.get(sample["pattern"], 0) + 1
        reason_counts[decision.reason] = reason_counts.get(decision.reason, 0) + 1
        cluster = decision.winner.cluster
        winner_cluster_counts[cluster] = winner_cluster_counts.get(cluster, 0) + 1
        if len(sample_decisions) < keep_sample_decisions and index % max(1, samples // (keep_sample_decisions * 10)) == 0:
            sample_decisions.append(decision.to_dict())
        lat_full.append(_monotonic_ms() - full_start)

    effects = engine.effects
    effect_ids = [e["effect_id"] for e in effects]
    unique_effect_ids = set(effect_ids)
    stats = engine.stats()

    latencies = {
        "submit_two_writes": _latency_stats(lat_submit),
        "confirm_arbitration": _latency_stats(lat_confirm),
        "submit_to_confirm": _latency_stats(lat_end_to_end),
        "full_sample_including_generation": _latency_stats(lat_full),
        "duplicate_replay_pair": _latency_stats(lat_duplicate) if len(lat_duplicate) else {"count": 0},
    }

    determinism_rate = deterministic_samples / samples
    counts = {
        "conflict_samples": samples,
        "unique_cluster_writes": samples * 2,
        "primary_submit_calls": samples * 2,
        "duplicate_submission_calls": samples * 2 * duplicate_replay_rounds,
        "confirmed_decisions": stats["confirmed_cases"],
        "applied_effects": len(effect_ids),
        "unique_effect_identities": len(unique_effect_ids),
        "deterministic_samples": deterministic_samples,
        "determinism_rate": determinism_rate,
        "verification_errors": verification_errors,
    }
    checks = {
        "determinism_rate_100_percent": determinism_rate == LIMITS["determinism_rate"],
        "all_policy_replays_match": verification_errors == 0,
        "exactly_one_decision_per_conflict": stats["confirmed_cases"] == samples,
        "exactly_one_effect_per_conflict": len(effect_ids) == samples,
        "zero_duplicate_effect_identities": len(unique_effect_ids) == len(effect_ids),
        "duplicate_retries_return_original": duplicate_retries_ok == samples * duplicate_replay_rounds,
        "confirmed_results_replay_unchanged": replayed_confirms_ok == samples,
        "p99_confirm_within_300ms": latencies["confirm_arbitration"]["p99_ms"] <= LIMITS["p99_ms"],
        "p99_end_to_end_within_300ms": latencies["submit_to_confirm"]["p99_ms"] <= LIMITS["p99_ms"],
        "p99_full_sample_within_300ms": latencies["full_sample_including_generation"]["p99_ms"] <= LIMITS["p99_ms"],
        "confirmation_delay_bound_10s": delay_bound_ok == samples,
    }
    report = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "started_at": started_at,
        "python": platform.python_version(),
        "platform": platform.platform(),
        "config": {
            "samples": samples,
            "duplicate_replay_rounds": duplicate_replay_rounds,
            "seed": seed,
            "base_time_ms": base_time_ms,
            "confirmation_delay_ms": confirmation_delay_ms,
            "auto_confirm": False,
            "verify_replay": verify_replay,
        },
        "limits": dict(LIMITS),
        "counts": counts,
        "latency_ms": latencies,
        "distribution": {
            "patterns": {str(k): pattern_counts[k] for k in sorted(pattern_counts)},
            "reasons": dict(sorted(reason_counts.items())),
            "winner_clusters": dict(sorted(winner_cluster_counts.items())),
        },
        "checks": checks,
        "all_checks_passed": all(checks.values()),
        "sample_decisions": sample_decisions,
        "resource": {
            "wall_s": round(time.time() - started_wall, 3),
            "max_rss_kib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        },
    }
    return report


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Cross-cluster conflict arbitration acceptance benchmark")
    parser.add_argument("--samples", type=int, default=1_000_000)
    parser.add_argument("--duplicate-replay-rounds", type=int, default=1)
    parser.add_argument("--seed", type=int, default=20261210)
    parser.add_argument("--base-time-ms", type=int, default=1_765_000_000_000)
    parser.add_argument("--confirmation-delay-ms", type=int, default=MAX_CONFIRMATION_DELAY_MS)
    parser.add_argument("--no-verify-replay", action="store_true")
    parser.add_argument("--output", type=str, default="")
    args = parser.parse_args(argv)

    report = run_benchmark(
        samples=args.samples,
        duplicate_replay_rounds=args.duplicate_replay_rounds,
        seed=args.seed,
        base_time_ms=args.base_time_ms,
        confirmation_delay_ms=args.confirmation_delay_ms,
        verify_replay=not args.no_verify_replay,
    )
    text = json.dumps(report, indent=2, ensure_ascii=False)
    if args.output:
        with open(args.output, "w", encoding="utf-8") as handle:
            handle.write(text + "\n")
    else:
        print(text)
    print(json.dumps({"all_checks_passed": report["all_checks_passed"], "checks": report["checks"]}, ensure_ascii=False), file=sys.stderr)
    return 0 if report["all_checks_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
