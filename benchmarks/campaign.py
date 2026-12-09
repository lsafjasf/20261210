"""Deterministic legal/budget-violation campaign.

The campaign deliberately separates the two budget dimensions:

* legal streams use a ratio ceiling at the grammar's safe upper bound and a
  terminator limit exactly equal to the emitted terminal run;
* ratio violations use highly repetitive wires with low ratio ceilings;
* terminator violations use terminal zero runs one or more markers over the
  caller limit.
"""

from __future__ import annotations

import json
import random
from typing import Any

import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from rlebudget import BudgetExceededError, StreamBudget, decode_rle, encode_rle  # noqa: E402


def _legal_stream(rng: random.Random, index: int) -> tuple[bytes, int, bytes]:
    pattern = index % 5
    size = rng.randrange(0, 20_000)
    if pattern == 0:
        raw = bytes(rng.randrange(256) for _ in range(size))
    elif pattern == 1:
        raw = bytes(rng.choice([0, 1, 0x5A, 0xFF]) for _ in range(size))
    elif pattern == 2:
        raw = (b"budgeted-rle-stream-" * (size // 20 + 1))[:size]
    elif pattern == 3:
        raw = bytes([rng.randrange(256)]) * size
    else:
        raw = bytes((i * 17 + index) & 0xFF for i in range(size))
    terminator_length = rng.randrange(1, 9)
    wire = encode_rle(raw, terminator_length=terminator_length)
    return wire, terminator_length, raw


def run_campaign(legal_trials: int = 100, violation_trials: int = 100, seed: int = 40052) -> dict[str, Any]:
    rng = random.Random(seed)
    legal_ok = 0
    legal_failures: list[dict[str, Any]] = []

    for index in range(legal_trials):
        wire, terminator_length, expected = _legal_stream(rng, index)
        budget = StreamBudget(128, terminator_length)
        try:
            actual = decode_rle(wire, budget)
        except Exception as error:  # campaign records every mismatch
            legal_failures.append({"index": index, "error": repr(error)})
            continue
        if actual == expected:
            legal_ok += 1
        else:
            legal_failures.append({
                "index": index,
                "expected_len": len(expected),
                "actual_len": len(actual),
            })

    ratio_trials = violation_trials // 2
    terminator_trials = violation_trials - ratio_trials
    violation_detected = 0
    reason_counts = {"expansion_ratio": 0, "terminator_length": 0}
    violation_failures: list[dict[str, Any]] = []

    for index in range(ratio_trials):
        run_length = rng.randrange(2_000, 120_000)
        symbol = rng.randrange(256)
        wire = encode_rle(bytes([symbol]) * run_length)
        ratio_limit = rng.choice([1, 2, 4, 8, 16, 32, 64, 96, 110, 120])
        try:
            decode_rle(wire, StreamBudget(ratio_limit, 32))
        except BudgetExceededError as error:
            if error.reason != "expansion_ratio":
                violation_failures.append({"index": index, "reason": error.reason})
                continue
            reason_counts[error.reason] += 1
            violation_detected += 1
        except Exception as error:
            violation_failures.append({"index": index, "error": repr(error)})

    for index in range(terminator_trials):
        payload = bytes(rng.randrange(256) for _ in range(rng.randrange(0, 500)))
        limit = rng.randrange(1, 17)
        actual_length = limit + rng.randrange(1, 32)
        wire = encode_rle(payload, terminator_length=actual_length)
        try:
            decode_rle(wire, StreamBudget(128, limit))
        except BudgetExceededError as error:
            crossed_length = limit + 1
            terminator_start = len(wire) - actual_length
            if (
                error.reason != "terminator_length"
                or error.actual != crossed_length
                or error.limit != limit
                or error.offset != terminator_start
            ):
                violation_failures.append({
                    "index": index,
                    "reason": error.reason,
                    "actual": error.actual,
                    "limit": error.limit,
                    "offset": error.offset,
                })
                continue
            reason_counts[error.reason] += 1
            violation_detected += 1
        except Exception as error:
            violation_failures.append({"index": index, "error": repr(error)})

    legal_rate = legal_ok / legal_trials if legal_trials else 1.0
    violation_rate = violation_detected / violation_trials if violation_trials else 1.0
    return {
        "seed": seed,
        "legal_trials": legal_trials,
        "legal_restored": legal_ok,
        "legal_rate": legal_rate,
        "legal_failures": legal_failures,
        "violation_trials": violation_trials,
        "violations_detected": violation_detected,
        "violation_rate": violation_rate,
        "reason_counts": reason_counts,
        "violation_failures": violation_failures,
        "passed": legal_rate == 1.0 and violation_rate == 1.0 and not legal_failures and not violation_failures,
    }


if __name__ == "__main__":
    result = run_campaign()
    print(json.dumps(result, ensure_ascii=False, indent=2))
    raise SystemExit(0 if result["passed"] else 1)
