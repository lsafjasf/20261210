from __future__ import annotations

import argparse
import array
import gc
import json
import math
import random
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from endian_numeric import (  # noqa: E402
    ByteOrderMismatch,
    DEFAULT_CACHE_LIMIT,
    NumericReader,
    write_numeric,
)
from endian_numeric.format import opposite_order  # noqa: E402

LOAD_LIMIT_SECONDS = 3.0
RANDOM_P99_ALLOWANCE_MS = 15.0
MIN_BATCH_RATIO = 0.80


def _percentile(samples: list[float], fraction: float) -> float:
    ordered = sorted(samples)
    position = max(0, math.ceil(fraction * len(ordered)) - 1)
    return ordered[position]


def _batch_mb_per_second(
    reader: NumericReader, block_items: int
) -> tuple[float, int]:
    started = time.perf_counter()
    items = 0
    total = 0
    for block in reader.iter_blocks(block_items):
        items += len(block)
        total += sum(block)
    elapsed = time.perf_counter() - started
    megabytes = items * reader.dtype.size / (1024 * 1024)
    return megabytes / max(elapsed, 1e-12), total


def _read_latencies(reader: NumericReader, indices: list[int]) -> list[float]:
    latencies = []
    for index in indices:
        started = time.perf_counter()
        reader.read(index)
        latencies.append(time.perf_counter() - started)
    return latencies


def run(
    size_mb: int, random_reads: int, block_items: int, seed: int
) -> dict[str, object]:
    dtype = "u64"
    item_size = 8
    count = size_mb * 1024 * 1024 // item_size
    if count < 2:
        raise ValueError("benchmark file must contain at least two values")
    rng = random.Random(seed)
    native_payload = rng.randbytes(count * item_size)
    logical_values = array.array("Q")
    logical_values.frombytes(native_payload)
    opposite_values = array.array("Q", logical_values)
    opposite_values.byteswap()
    converted_payload = opposite_values.tobytes()
    native = sys.byteorder
    converted = opposite_order(native)

    with tempfile.TemporaryDirectory(prefix="endian-numeric-bench-") as directory:
        root = Path(directory)
        native_path = root / "native.num"
        converted_path = root / "converted.num"
        write_numeric(native_path, native_payload, dtype, byte_order=native)
        write_numeric(converted_path, converted_payload, dtype, byte_order=converted)

        gc.collect()
        gc.disable()
        native_reader = None
        converted_reader = None
        try:
            native_reader = NumericReader(native_path, source_order="original")
            converted_reader = NumericReader(converted_path, source_order="original")
            load_native = native_reader.load_seconds
            load_converted = converted_reader.load_seconds

            sample_indices = [rng.randrange(count) for _ in range(min(4096, count))]
            mismatches = 0
            for index in sample_indices:
                expected = logical_values[index]
                if native_reader.read(index) != expected:
                    mismatches += 1
                if converted_reader.read(index) != expected:
                    mismatches += 1

            detection_attempts = 0
            detection_hits = 0
            if converted != native:
                detection_attempts = 1
                try:
                    NumericReader(converted_path, source_order=native)
                except ByteOrderMismatch:
                    detection_hits = 1

            random_indices = [rng.randrange(count) for _ in range(random_reads)]
            _read_latencies(native_reader, random_indices[:1000])
            _read_latencies(converted_reader, random_indices[:1000])
            baseline_latencies = _read_latencies(native_reader, random_indices)
            converted_latencies = _read_latencies(converted_reader, random_indices)
            baseline_p99 = _percentile(baseline_latencies, 0.99) * 1000
            converted_p99 = _percentile(converted_latencies, 0.99) * 1000
            p99_increase = converted_p99 - baseline_p99

            baseline_batch, baseline_total = _batch_mb_per_second(
                native_reader, block_items
            )
            converted_batch, converted_total = _batch_mb_per_second(
                converted_reader, block_items
            )
            batch_ratio = converted_batch / max(baseline_batch, 1e-12)

            cache_bytes = max(
                native_reader.cache_bytes, converted_reader.cache_bytes
            )
        finally:
            gc.enable()
            if native_reader is not None:
                native_reader.close()
            if converted_reader is not None:
                converted_reader.close()

    result = {
        "file_mb": size_mb,
        "item_count": count,
        "host_order": native,
        "converted_order": converted,
        "load": {
            "native_s": load_native,
            "converted_s": load_converted,
            "limit_s": LOAD_LIMIT_SECONDS,
            "pass": max(load_native, load_converted) <= LOAD_LIMIT_SECONDS,
        },
        "values": {
            "checked": len(sample_indices),
            "comparisons": len(sample_indices) * 2,
            "mismatches": mismatches,
            "pass": mismatches == 0,
        },
        "wrong_order": {
            "attempts": detection_attempts,
            "detected": detection_hits,
            "rate": detection_hits / detection_attempts if detection_attempts else 1.0,
            "pass": detection_hits == detection_attempts,
        },
        "random_read": {
            "samples": random_reads,
            "baseline_p99_ms": baseline_p99,
            "converted_p99_ms": converted_p99,
            "increase_ms": p99_increase,
            "allowance_ms": RANDOM_P99_ALLOWANCE_MS,
            "pass": p99_increase <= RANDOM_P99_ALLOWANCE_MS,
        },
        "batch": {
            "baseline_mb_s": baseline_batch,
            "converted_mb_s": converted_batch,
            "ratio": batch_ratio,
            "minimum_ratio": MIN_BATCH_RATIO,
            "reduction_match": baseline_total == converted_total,
            "pass": (
                batch_ratio >= MIN_BATCH_RATIO
                and baseline_total == converted_total
            ),
        },
        "metadata_cache": {
            "bytes": cache_bytes,
            "limit_bytes": DEFAULT_CACHE_LIMIT,
            "pass": cache_bytes <= DEFAULT_CACHE_LIMIT,
        },
    }
    result["overall_pass"] = all(
        section["pass"]
        for key, section in result.items()
        if isinstance(section, dict) and "pass" in section
    )
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mb", type=int, default=64, help="benchmark payload size")
    parser.add_argument("--random-reads", type=int, default=10_000)
    parser.add_argument("--block-items", type=int, default=65_536)
    parser.add_argument("--seed", type=int, default=20261210)
    parser.add_argument("--json", action="store_true", help="emit JSON only")
    args = parser.parse_args()
    result = run(args.mb, args.random_reads, args.block_items, args.seed)
    print(json.dumps(result, indent=2, ensure_ascii=False))
    if not args.json:
        status = "PASS" if result["overall_pass"] else "FAIL"
        print(f"\n{status}: cross-order benchmark against acceptance thresholds")
    return 0 if result["overall_pass"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
