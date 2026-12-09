"""Small end-to-end demonstration of per-stream RLE budgets."""

from __future__ import annotations

import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from rlebudget import (
    BudgetExceededError,
    StreamBudget,
    decode_rle,
    encode_rle,
)


def main() -> int:
    sample = (b"budgeted run-length sample\n" * 20) + b"A" * 4096
    wire = encode_rle(sample)
    budget = StreamBudget(max_expansion_ratio=128, max_terminator_length=1)
    restored = decode_rle(wire, budget)
    print(f"sample: {len(sample)} bytes -> {len(wire)} wire bytes")
    print(f"roundtrip exact: {restored == sample}")
    print(f"observed ratio: {len(sample) / len(wire):.2f}x; budget: 128x")

    hostile_ratio = encode_rle(b"Z" * 100_000)
    try:
        decode_rle(hostile_ratio, StreamBudget(max_expansion_ratio=16, max_terminator_length=1))
    except BudgetExceededError as error:
        print(f"ratio budget rejected: {error.code} at offset {error.offset}")

    hostile_terminator = encode_rle(b"end", terminator_length=12)
    try:
        decode_rle(hostile_terminator, StreamBudget(max_expansion_ratio=128,
                                                     max_terminator_length=4))
    except BudgetExceededError as error:
        print(f"terminator budget rejected: {error.code} "
              f"(crossed at {error.actual} markers, limit={error.limit})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
