"""Run every acceptance benchmark and evaluate the stated gates."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from bench import compaction_bench, memory_bench, read_bench


def main() -> int:
    root = Path(__file__).resolve().parents[1] / "bench-data"
    print("== read benchmark ==")
    reads = read_bench.run(str(root / "reads"))
    for name, value in reads.items():
        print(f"  {name}: {value:.4f}" if isinstance(value, float) else f"  {name}: {value}")

    print("== memory benchmark ==")
    memory = memory_bench.run(str(root / "memory"))
    for name, value in memory.items():
        print(f"  {name}: {value:.4f}" if isinstance(value, float) else f"  {name}: {value}")

    print("== compaction benchmark ==")
    compaction = compaction_bench.run(str(root / "compaction"))
    for name, value in compaction.items():
        print(f"  {name}: {value:.4f}" if isinstance(value, float) else f"  {name}: {value}")

    gates = [
        ("p99 point read <= 80 ms", reads["point_p99_ms"] <= 80.0),
        ("zero stale hits", reads["stale_hits"] == 0),
        ("zero duplicate rows", reads["duplicate_rows"] == 0),
        ("snapshot stability 100%", reads["snapshot_stability"] == 1.0),
        ("per-read memory < 4 MiB", memory["within_4mib"]),
        ("compaction throughput drop <= 20%", compaction["within_20pct_budget"]),
    ]
    print("== acceptance gates ==")
    failed = 0
    for label, ok in gates:
        print(f"  [{'PASS' if ok else 'FAIL'}] {label}")
        failed += 0 if ok else 1
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
