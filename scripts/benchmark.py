#!/usr/bin/env python3
"""Acceptance benchmark for integrity-gated block consumption."""

from __future__ import annotations

import argparse
import gc
import json
import mmap
import os
import resource
import statistics
import struct
import sys
import tempfile
import time
import tracemalloc
from pathlib import Path
from typing import Callable

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from blockgate import read_consume, scan_consume, write_blocks  # noqa: E402
from blockgate.format import (  # noqa: E402
    BLOCK_HEADER,
    BLOCK_HEADER_SIZE,
    BLOCK_MAGIC,
    FILE_FOOTER_SIZE,
    FILE_HEADER_SIZE,
    FOOTER_MAGIC,
)

BLOCK_COUNT = 1000
BLOCK_SIZE = 16 * 1024
MEMORY_LIMIT_MB = 256.0
THROUGHPUT_FLOOR = 0.90
LATENCY_CEILING = 1.15


def business_handler(payload: bytes) -> int:
    # Model a binary-record consumer: the payload is a sequence of 4-byte
    # little-endian counters that the downstream stage parses and aggregates.
    return sum(value[0] for value in struct.iter_unpack("<I", payload))


def baseline_read(path: str, handler: Callable[[bytes], object]) -> int:
    """Parse the same framing while intentionally skipping integrity checks."""

    count = 0
    with open(path, "rb") as source:
        source.read(FILE_HEADER_SIZE)
        while True:
            raw = source.read(BLOCK_HEADER_SIZE)
            if raw[:4] == FOOTER_MAGIC:
                source.read(FILE_FOOTER_SIZE - BLOCK_HEADER_SIZE)
                return count
            if raw[:4] != BLOCK_MAGIC:
                raise RuntimeError("unexpected record")
            _magic, _index, payload_size, _crc = BLOCK_HEADER.unpack(
                raw[: BLOCK_HEADER.size]
            )
            payload = source.read(payload_size)
            handler(payload)
            count += 1


def baseline_scan(path: str, handler: Callable[[bytes], object]) -> int:
    count = 0
    with open(path, "rb") as source:
        with mmap.mmap(source.fileno(), 0, access=mmap.ACCESS_READ) as data:
            cursor = FILE_HEADER_SIZE
            while cursor < len(data):
                raw = data[cursor : cursor + BLOCK_HEADER_SIZE]
                if raw[:4] == FOOTER_MAGIC:
                    return count
                _magic, _index, payload_size, _crc = BLOCK_HEADER.unpack(
                    raw[: BLOCK_HEADER.size]
                )
                start = cursor + BLOCK_HEADER_SIZE
                payload = data[start : start + payload_size]
                handler(payload)
                cursor = start + payload_size
                count += 1
    return count


def gated_scan(path: str, handler: Callable[[object], object]) -> int:
    report = scan_consume(
        path,
        lambda block: handler(block.payload),
        continue_on_error=False,
    )
    return report.blocks_verified


def compare(
    baseline: Callable[[], object],
    gated: Callable[[], object],
    rounds: int,
) -> tuple[float, float, float, float]:
    baseline_samples: list[float] = []
    gated_samples: list[float] = []
    throughput_ratios: list[float] = []
    latency_ratios: list[float] = []
    for index in range(rounds):
        if index % 2 == 0:
            started = time.perf_counter()
            baseline()
            baseline_s = time.perf_counter() - started
            started = time.perf_counter()
            gated()
            gated_s = time.perf_counter() - started
        else:
            started = time.perf_counter()
            gated()
            gated_s = time.perf_counter() - started
            started = time.perf_counter()
            baseline()
            baseline_s = time.perf_counter() - started
        baseline_samples.append(baseline_s)
        gated_samples.append(gated_s)
        throughput_ratios.append(baseline_s / gated_s)
        latency_ratios.append(gated_s / baseline_s)
    return (
        statistics.median(baseline_samples),
        statistics.median(gated_samples),
        statistics.median(throughput_ratios),
        statistics.median(latency_ratios),
    )


def measure_memory(path: str) -> dict[str, float]:
    gc.collect()
    base_rss_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    tracemalloc.start()
    tracemalloc.reset_peak()
    scan_consume(
        path,
        lambda block: business_handler(block.payload),
        continue_on_error=False,
    )
    _current, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    peak_rss_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return {
        "peak_heap_mb": peak / (1024 * 1024),
        "peak_rss_mb": max(base_rss_kb, peak_rss_kb) * 1024 / (1024 * 1024),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--blocks", type=int, default=BLOCK_COUNT)
    parser.add_argument("--block-size", type=int, default=BLOCK_SIZE)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--report", type=Path)
    args = parser.parse_args(argv)
    if args.blocks <= 0:
        parser.error("--blocks must be positive")
    if args.block_size <= 0:
        parser.error("--block-size must be positive")
    if args.rounds <= 0:
        parser.error("--rounds must be positive")
    if args.block_size % 4:
        parser.error("--block-size must be a multiple of 4")

    def payload_stream():
        for block_index in range(args.blocks):
            yield bytes(
                ((block_index * 31 + byte_index) & 0xFF)
                for byte_index in range(args.block_size)
            )

    with tempfile.TemporaryDirectory(
        prefix=".blockgate-bench-", dir=ROOT
    ) as tempdir:
        path = os.path.join(tempdir, "blocks.bin")
        write_blocks(path, payload_stream())
        gc.collect()

        # Warm page cache before comparing the two paths.
        baseline_read(path, business_handler)
        read_consume(path, lambda block: business_handler(block.payload))

        (
            baseline_read_s,
            gated_read_s,
            read_throughput_ratio,
            read_latency_ratio,
        ) = compare(
            lambda: baseline_read(path, business_handler),
            lambda: read_consume(
                path, lambda block: business_handler(block.payload)
            ),
            args.rounds,
        )
        (
            baseline_scan_s,
            gated_scan_s,
            scan_throughput_ratio,
            scan_latency_ratio,
        ) = compare(
            lambda: baseline_scan(path, business_handler),
            lambda: gated_scan(path, business_handler),
            args.rounds,
        )
        memory = measure_memory(path)

    checks = {
        "read_throughput": read_throughput_ratio >= THROUGHPUT_FLOOR,
        "scan_throughput": scan_throughput_ratio >= THROUGHPUT_FLOOR,
        "read_latency": read_latency_ratio <= LATENCY_CEILING,
        "scan_latency": scan_latency_ratio <= LATENCY_CEILING,
        "peak_memory": memory["peak_rss_mb"] <= MEMORY_LIMIT_MB,
    }
    report = {
        "blocks": args.blocks,
        "block_size": args.block_size,
        "read": {
            "baseline_s": baseline_read_s,
            "gated_s": gated_read_s,
            "throughput_ratio": read_throughput_ratio,
            "latency_ratio": read_latency_ratio,
        },
        "scan": {
            "baseline_s": baseline_scan_s,
            "gated_s": gated_scan_s,
            "throughput_ratio": scan_throughput_ratio,
            "latency_ratio": scan_latency_ratio,
        },
        "memory": memory,
        "thresholds": {
            "throughput_floor": THROUGHPUT_FLOOR,
            "latency_ceiling": LATENCY_CEILING,
            "memory_limit_mb": MEMORY_LIMIT_MB,
        },
        "checks": checks,
        "ok": all(checks.values()),
    }
    encoded = json.dumps(report, indent=2, sort_keys=True)
    print(encoded)
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(encoded + "\n", encoding="utf-8")
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
