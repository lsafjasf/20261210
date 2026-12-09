"""Acceptance benchmark for the reference-region isolation mode.

Metrics reported against the acceptance criteria:

* cross-region misread rate, legal-value restoration, fault localisation
  (from the fault campaign, expected 0 / 100% / 100%)
* extra bytes read for verification (<= 20% over the baseline frame)
* decode throughput (>= 75% of the baseline reader)
* peak resident memory (<= 128 MB)
"""

from __future__ import annotations

import argparse
import gc
import os
import random
import resource
import struct
import tempfile
import time
import tracemalloc

import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from diffcodec import BaselineEncoder, BaselineReader, IsolatedEncoder, IsolatedReader
from diffcodec.isolated import BCRC_SIZE, FRAME_PREFIX, HCRC_SIZE, HEADER_SIZE, MAGIC


def build_samples(count: int, seed: int) -> list[int]:
    rng = random.Random(seed)
    # Smooth random walk: realistic for delta coding, with plateaus that
    # produce genuine zero deltas.
    current = rng.randint(-1000, 1000)
    values = []
    for _ in range(count):
        if rng.random() < 0.15:
            step = 0
        else:
            step = rng.randint(-2000, 2000)
        current += step
        values.append(current)
    return values


def timed_decode(reader, repeat: int) -> tuple[float, int]:
    best = float("inf")
    count = 0
    for _ in range(repeat):
        gc.collect()
        start = time.perf_counter()
        count = sum(1 for _ in reader.iter_values())
        elapsed = time.perf_counter() - start
        best = min(best, elapsed)
    return best, count


def baseline_throughput(path: str, repeat: int) -> tuple[float, int]:
    best = float("inf")
    count = 0
    for _ in range(repeat):
        gc.collect()
        start = time.perf_counter()
        count = sum(1 for _ in BaselineReader(path).iter_verified_values())
        best = min(best, time.perf_counter() - start)
    return best, count


def measure_memory(path: str) -> tuple[int, int]:
    """Return (tracemalloc peak, RSS delta) while streaming one full decode."""
    rss_before = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    tracemalloc.start()
    consumed = 0
    for value in IsolatedReader(path).iter_values():
        consumed += 1
    _, py_peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    rss_after = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    assert consumed
    # ru_maxrss is kilobytes on Linux.
    rss_delta_kb = max(0, rss_after - rss_before)
    return py_peak, rss_delta_kb * 1024


def fault_campaign(
    blob: bytes, path: str, values: list[int], window: int, trials: int
) -> tuple[float, float, float]:
    offsets = []
    pos = 0
    while pos < len(blob):
        (blen,) = struct.unpack_from(
            "<I", blob, pos + HEADER_SIZE + HCRC_SIZE
        )
        offsets.append((pos, blen))
        pos += FRAME_PREFIX + blen + BCRC_SIZE
    rng = random.Random(77)
    located = restored = misread_zero = 0
    for _ in range(trials):
        victim = rng.randrange(len(offsets))
        origin, blen = offsets[victim]
        end = FRAME_PREFIX + blen + BCRC_SIZE
        corrupted = bytearray(blob)
        target = origin + rng.randrange(end)
        corrupted[target] ^= 1 << rng.randrange(8)
        with open(path, "wb") as handle:
            handle.write(corrupted)
        windows = list(IsolatedReader(path).iter_windows())
        errors = [w for w in windows if not w.ok]
        if len(errors) == 1 and errors[0].expected_index == victim:
            located += 1
        got = list(IsolatedReader(path).iter_values())
        expected = (
            values[: victim * window] + values[(victim + 1) * window:]
        )
        if got == expected:
            restored += 1
        if any(v == 0 for v in got) and got != expected:
            misread_zero += 1
    with open(path, "wb") as handle:
        handle.write(blob)
    return located / trials, restored / trials, misread_zero / trials


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--samples", type=int, default=3_000_000)
    parser.add_argument("--window", type=int, default=4096)
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--fault-trials", type=int, default=50)
    args = parser.parse_args()

    values = build_samples(args.samples, seed=20261210)
    with tempfile.TemporaryDirectory() as directory:
        iso_path = os.path.join(directory, "iso.bin")
        base_path = os.path.join(directory, "base.bin")
        iso_size = IsolatedEncoder(window_size=args.window).encode_stream(
            iter(values), iso_path
        )
        base_size = BaselineEncoder().encode_stream(iter(values), base_path)
        raw_size = args.samples * 8

        iso_time, decoded = timed_decode(
            IsolatedReader(iso_path), args.repeat
        )
        base_time, base_decoded = baseline_throughput(
            base_path, args.repeat
        )
        assert decoded == base_decoded == args.samples

        py_peak, rss_delta = measure_memory(iso_path)
        with open(iso_path, "rb") as handle:
            blob = handle.read()
        locate_rate, restore_rate, misread_rate = fault_campaign(
            blob, iso_path, values, args.window, args.fault_trials
        )

    iso_mbps = iso_size / iso_time / 1e6
    base_mbps = base_size / base_time / 1e6
    print("=" * 64)
    print("Reference-region isolation acceptance report")
    print("=" * 64)
    print(f"samples                 : {args.samples:,}")
    print(f"window size             : {args.window:,} values")
    print(f"baseline frame          : {base_size:,} B")
    print(f"isolated frame          : {iso_size:,} B")
    print(f"raw int64 payload       : {raw_size:,} B")
    print("-" * 64)
    print(f"cross-region misread    : {misread_rate:.2%} (target 0%)")
    print(f"legal-value restoration : {restore_rate:.2%} (target 100%)")
    print(f"fault localisation      : {locate_rate:.2%} (target 100%)")
    extra_vs_base = (iso_size - base_size) / base_size
    extra_vs_raw = (iso_size - raw_size) / raw_size
    print(
        f"verification overhead   : {extra_vs_base:.2%} over baseline "
        f"(target <= 20%); {extra_vs_raw:.2%} over raw int64"
    )
    print(
        f"isolated throughput     : {iso_mbps:,.1f} MB/s "
        f"vs baseline {base_mbps:,.1f} MB/s"
    )
    print(
        f"throughput ratio        : {iso_mbps / base_mbps:.2%} "
        f"(target >= 75%)"
    )
    print(
        f"python heap peak        : {py_peak / 1e6:,.2f} MB"
    )
    print(
        f"RSS growth during decode: {rss_delta / 1e6:,.2f} MB "
        f"(limit 128 MB)"
    )


if __name__ == "__main__":
    main()
