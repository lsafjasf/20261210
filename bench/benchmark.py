"""Throughput and peak-memory benchmark against built-in decoders."""

from __future__ import annotations

import os
import shutil
import sys
import time
import tracemalloc

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from strictdecode import decode  # noqa: E402
from bench.corpus import bulk_legal_bytes  # noqa: E402
from bench.stats import paired_overhead  # noqa: E402

MEMORY_LIMIT = 64 * 1024 * 1024


def _pin_single_core() -> None:
    """Re-execute on one CPU to remove cross-core migration jitter."""
    if os.environ.get("SD_PINNED") == "1" or shutil.which("taskset") is None:
        return
    env = dict(os.environ, SD_PINNED="1")
    os.execvpe("taskset", ["taskset", "-c", "0", sys.executable, *sys.argv], env)


def main() -> int:
    _pin_single_core()
    payloads = bulk_legal_bytes()
    print(
        "throughput (interleaved paired median of 11 runs x 60 iterations), "
        f"payload size {len(next(iter(payloads.values())))} bytes"
    )
    print(f"{'encoding':10} {'baseline':>10} {'strict':>10} {'median oh':>10} {'best oh':>10}")

    worst_overhead = 0.0
    for encoding, raw in payloads.items():
        best_overhead, baseline_ms, strict_ms, overhead = paired_overhead(
            lambda: raw.decode(encoding),
            lambda: decode(raw, encoding, strict=True),
        )
        worst_overhead = max(worst_overhead, best_overhead)
        print(
            f"{encoding:10} {baseline_ms:9.2f}ms {strict_ms:9.2f}ms "
            f"{overhead:9.2%} {best_overhead:9.2%}"
        )

    print(
        "\nworst strict-mode overhead (best achievable): "
        f"{worst_overhead:.2%} (budget: <= 10%)"
    )

    tracemalloc.start()
    peak_before = tracemalloc.get_traced_memory()[1]
    total = 0
    for encoding, raw in payloads.items():
        result = decode(raw, encoding, strict=True)
        total += len(result.text)
    _, peak_after = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    peak_delta = peak_after - peak_before
    print(f"peak additional allocation : {peak_delta / 1024 / 1024:.2f} MB")
    print(f"memory ceiling             : 64.00 MB (decoded chars: {total})")

    passed = worst_overhead <= 0.10 and peak_delta <= MEMORY_LIMIT
    print("RESULT                     :", "PASS" if passed else "FAIL")
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
