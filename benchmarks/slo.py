"""Shared SLO workloads and a subprocess memory probe."""

from __future__ import annotations

import argparse
import json
import resource
import sys
import time
import zlib
from pathlib import Path
from typing import Callable

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from rlebudget import ChecksumSink, CountingSink, StreamBudget, decode_rle_to_sink  # noqa: E402

SYMBOL = 0x5A
DEFAULT_OUTPUT_MIB = 120


def build_repetitive_wire(output_bytes: int, symbol: int = SYMBOL) -> bytes:
    """Build a canonical one-symbol RLE wire with exactly ``output_bytes`` output."""
    wire = bytearray()
    remaining = output_bytes
    while remaining > 0:
        count = min(255, remaining)
        wire.append(count)
        wire.append(symbol)
        remaining -= count
    wire.append(0)
    return bytes(wire)


def baseline_decode(wire: bytes, sink: CountingSink) -> int:
    """Minimal unbudgeted RLE decoder used as the performance baseline."""
    index = 0
    size = len(wire)
    output_bytes = 0
    while index < size:
        count = wire[index]
        index += 1
        if count == 0:
            if index != size:
                raise ValueError("trailing bytes after baseline terminator")
            break
        if index >= size:
            raise ValueError("truncated baseline run symbol")
        symbol = wire[index]
        index += 1
        sink.write_run(symbol, count)
        output_bytes += count
    else:
        raise ValueError("missing baseline terminator")
    return output_bytes


def budget_decode(wire: bytes, sink: CountingSink, budget: StreamBudget) -> object:
    return decode_rle_to_sink(wire, sink, budget)


def time_runner(
    runner: Callable[[bytes, CountingSink], object],
    wire: bytes,
    repeats: int,
) -> tuple[float, list[float], int]:
    times_ms: list[float] = []
    output_bytes = 0
    for _ in range(repeats):
        sink = CountingSink()
        start = time.perf_counter()
        result = runner(wire, sink)
        elapsed_ms = (time.perf_counter() - start) * 1000.0
        times_ms.append(elapsed_ms)
        output_bytes = sink.output_bytes
        stats_output = getattr(result, "decoded_bytes", None)
        if stats_output is not None:
            output_bytes = stats_output
    return min(times_ms), times_ms, output_bytes


def memory_probe(output_mib: int = DEFAULT_OUTPUT_MIB) -> dict[str, object]:
    output_bytes = output_mib * 1024 * 1024
    wire = build_repetitive_wire(output_bytes)
    budget = StreamBudget(max_expansion_ratio=128, max_terminator_length=16)
    sink = ChecksumSink()

    expected_crc = 0
    block = bytes([SYMBOL]) * (1024 * 1024)
    for _ in range(output_mib):
        expected_crc = zlib.crc32(block, expected_crc) & 0xFFFFFFFF

    start = time.perf_counter()
    stats = decode_rle_to_sink(wire, sink, budget)
    decode_ms = (time.perf_counter() - start) * 1000.0
    peak_rss_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    vm_hwm_kib = peak_rss_kb
    try:
        for status_line in Path("/proc/self/status").read_text(encoding="utf-8").splitlines():
            if status_line.startswith("VmHWM:"):
                vm_hwm_kib = int(status_line.split()[1])
                break
    except OSError:
        pass

    if stats.decoded_bytes != output_bytes or sink.crc32 != expected_crc:
        raise AssertionError(
            f"memory probe restoration failed: bytes={stats.decoded_bytes}/{output_bytes} "
            f"crc={sink.crc32:08x}/{expected_crc:08x}"
        )

    return {
        "output_mib": output_mib,
        "output_bytes": output_bytes,
        "wire_bytes": len(wire),
        "decode_ms": decode_ms,
        "peak_rss_kib": peak_rss_kb,
        "vm_hwm_kib": vm_hwm_kib,
        "peak_rss_kib_reported": vm_hwm_kib,
        "peak_rss_mib": vm_hwm_kib / 1024.0,
        "crc32": f"{sink.crc32:08x}",
        "restored_exactly": True,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--memory-probe", action="store_true")
    parser.add_argument("--output-mib", type=int, default=DEFAULT_OUTPUT_MIB)
    args = parser.parse_args()
    if args.memory_probe:
        print(json.dumps(memory_probe(args.output_mib), ensure_ascii=False, indent=2))
        return 0
    parser.error("only --memory-probe is supported by slo_probe")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
