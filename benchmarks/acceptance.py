"""Acceptance runner for bitcodetable diagnostic loading and decoding."""

from __future__ import annotations

import argparse
import gc
import hashlib
import json
import os
import random
import resource
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from bitcodetable import (  # noqa: E402
    BitstreamError,
    CodeTable,
    CodeTableError,
    decode_frame,
    decode_payload,
    encode_frame,
    encode_symbols,
    inspect_code_table,
    parse_header,
)

MEMORY_LIMIT_KIB = 128 * 1024
ANOMALY_LIMIT_SECONDS = 2.0
THROUGHPUT_MIN_RATIO = 0.85

FIXED_TABLE_ENTRIES = [(index, format(index, "08b")) for index in range(256)]
FIXED_TABLE = CodeTable(FIXED_TABLE_ENTRIES)
VARIABLE_TABLE_ENTRIES = [
    (0, "0"),
    (1, "10"),
    (2, "110"),
    (3, "1110"),
    (4, "11110"),
    (5, "111110"),
    (6, "1111110"),
    (7, "1111111"),
]
VARIABLE_TABLE = CodeTable(VARIABLE_TABLE_ENTRIES)


@dataclass
class Case:
    case_id: str
    expected_code: str
    action: Any
    expected_stop: Any = None
    expected_conflict: Any = None


def _table_case(
    case_id: str,
    entries,
    expected_code: str,
    expected_stop=None,
    expected_conflict=None,
) -> Case:
    return Case(
        case_id,
        expected_code,
        lambda: CodeTable(entries),
        expected_stop,
        expected_conflict,
    )


def _named_table_cases() -> list[Case]:
    return [
        _table_case("empty-table", [], "EMPTY_TABLE", 0, None),
        _table_case("root-gap", [("A", "0")], "INCOMPLETE_CODE_TABLE", "1", "1"),
        _table_case(
            "nested-gap",
            [("A", "00"), ("B", "01"), ("C", "10")],
            "INCOMPLETE_CODE_TABLE",
            "11",
            "11",
        ),
        _table_case(
            "exact-conflict",
            [("A", "00"), ("B", "01"), ("C", "00")],
            "CODEWORD_CONFLICT",
            2,
            0,
        ),
        _table_case(
            "short-prefix-first",
            [("A", "0"), ("B", "10"), ("C", "1")],
            "CODEWORD_CONFLICT",
            2,
            1,
        ),
        _table_case(
            "long-prefix-first",
            [("A", "10"), ("B", "0"), ("C", "1")],
            "CODEWORD_CONFLICT",
            2,
            0,
        ),
        _table_case(
            "invalid-code-syntax",
            [("A", "00"), ("B", "0x")],
            "INVALID_CODEWORD_SYNTAX",
            1,
            None,
        ),
        _table_case(
            "duplicate-symbol",
            [("A", "00"), ("B", "01"), ("A", "10")],
            "DUPLICATE_SYMBOL",
            2,
            0,
        ),
    ]


def _random_table_cases(rng: random.Random) -> list[Case]:
    cases: list[Case] = []
    for index in range(24):
        mode = index % 3
        entries = list(FIXED_TABLE_ENTRIES)
        if mode == 0:
            victim = rng.randrange(1, len(entries))
            duplicate_code = entries[rng.randrange(victim)][1]
            entries[victim] = (entries[victim][0], duplicate_code)
            cases.append(
                _table_case(
                    f"random-conflict-{index}",
                    entries,
                    "CODEWORD_CONFLICT",
                    victim,
                    duplicate_code,
                )
            )
        elif mode == 1:
            victim = rng.randrange(len(entries))
            removed_code = entries[victim][1]
            del entries[victim]
            cases.append(
                _table_case(
                    f"random-nested-gap-{index}",
                    entries,
                    "INCOMPLETE_CODE_TABLE",
                    removed_code,
                    removed_code,
                )
            )
        else:
            victim = rng.randrange(len(entries))
            entries[victim] = (entries[victim][0], "2" + entries[victim][1][1:])
            cases.append(
                _table_case(
                    f"random-invalid-syntax-{index}",
                    entries,
                    "INVALID_CODEWORD_SYNTAX",
                    victim,
                    None,
                )
            )
    return cases


def _truncated_cases(rng: random.Random) -> list[Case]:
    symbols = [rng.randrange(8) for _ in range(200)]
    payload = encode_symbols(VARIABLE_TABLE, symbols)
    cases: list[Case] = []
    for index in range(40):
        cut = 1 + rng.randrange(max(1, len(payload) - 1))
        if cut >= len(payload):
            cut = len(payload) - 1
        cases.append(
            Case(
                f"truncated-code-{index}",
                "TRUNCATED_CODE",
                lambda cut=cut: decode_payload(
                    VARIABLE_TABLE,
                    payload[:cut],
                    symbol_count=len(symbols),
                ),
                cut * 8,
                None,
            )
        )
    return cases


def _frame_cases() -> list[Case]:
    symbols = bytes([0, 1, 2, 3, 2, 1] * 29)
    frame = encode_frame(VARIABLE_TABLE, symbols)
    frame_header = frame[:20]
    payload_len = len(frame) - 24
    damaged_payload = bytearray(frame)
    damaged_payload[20] ^= 1
    bad_frame = b"X" + frame[1:]
    return [
        Case(
            "crc-error-18",
            "FRAME_HEADER_CRC_MISMATCH",
            lambda: decode_frame(
                frame_header[:8] + bytes([frame[8] ^ 1]) + frame[9:],
                VARIABLE_TABLE,
            ),
            16 * 8,
            None,
        ),
        Case(
            "crc-error-23",
            "PAYLOAD_CRC_MISMATCH",
            lambda: decode_frame(bytes(damaged_payload), VARIABLE_TABLE),
            (20 + payload_len) * 8,
            None,
        ),
        Case(
            "bad-frame-magic",
            "BAD_FRAME_MAGIC",
            lambda: decode_frame(bad_frame, VARIABLE_TABLE),
            0,
            None,
        ),
    ]


def _location_matches(actual, expected) -> bool:
    if expected is None:
        return actual is None
    if actual is None:
        return False
    if isinstance(expected, int):
        return actual.entry == expected or actual.bit_offset == expected
    if isinstance(expected, str):
        return actual.path == expected
    return actual == expected


def _execute_case(case: Case) -> dict[str, object]:
    started = time.perf_counter()
    actual_code = None
    stop = None
    conflict = None
    try:
        case.action()
    except (CodeTableError, BitstreamError) as error:
        actual_code = error.code.value
        stop = error.stop
        conflict = error.conflict
    elapsed = time.perf_counter() - started
    code_match = actual_code == case.expected_code
    stop_match = code_match and _location_matches(stop, case.expected_stop)
    conflict_match = code_match and _location_matches(conflict, case.expected_conflict)
    return {
        "id": case.case_id,
        "ok": code_match and stop_match and conflict_match and elapsed <= ANOMALY_LIMIT_SECONDS,
        "expected_code": case.expected_code,
        "actual_code": actual_code,
        "stop_match": stop_match,
        "conflict_match": conflict_match,
        "elapsed_seconds": elapsed,
        "stop": None if stop is None else stop.as_dict(),
        "conflict": None if conflict is None else conflict.as_dict(),
    }


def _legal_streams(streams: int = 90, total_symbols: int = 106000) -> dict[str, object]:
    counts = [total_symbols // streams] * streams
    for index in range(total_symbols - sum(counts)):
        counts[index] += 1
    failures: list[str] = []
    symbols_total = 0
    symbols_matched = 0
    started = time.perf_counter()
    for index, count in enumerate(counts):
        if index % 2 == 0:
            table = CodeTable(FIXED_TABLE_ENTRIES)
            symbols = bytes((position * 73 + index * 11) & 0xFF for position in range(count))
        else:
            table = CodeTable(VARIABLE_TABLE_ENTRIES)
            symbols = bytes((position * 3 + index) & 0x7 for position in range(count))
        frame = encode_frame(table, symbols)
        decoded = decode_frame(frame, table)
        symbols_total += len(symbols)
        if decoded == symbols:
            symbols_matched += len(symbols)
        else:
            failures.append(f"stream-{index}")
    elapsed = time.perf_counter() - started
    return {
        "streams": streams,
        "symbols_total": symbols_total,
        "symbols_matched": symbols_matched,
        "agreement_rate": (
            symbols_matched / symbols_total if symbols_total else 1.0
        ),
        "failures": failures,
        "elapsed_seconds": elapsed,
    }


def _baseline_decode(frame: bytes, table: CodeTable) -> bytes:
    header = parse_header(frame)
    payload = frame[header.payload_offset : header.payload_offset + header.payload_len]
    mapping = table.code_to_symbol
    output = bytearray()
    bit_pos = 0
    limit = len(payload) * 8
    for _ in range(header.symbol_count):
        code = ""
        while code not in mapping:
            if bit_pos >= limit:
                raise RuntimeError("baseline payload ended early")
            byte = payload[bit_pos >> 3]
            code += "1" if byte & (0x80 >> (bit_pos & 7)) else "0"
            bit_pos += 1
        output.append(mapping[code])
    return bytes(output)


def _throughput(symbol_count: int = 2_000_000, repeats: int = 3) -> dict[str, object]:
    symbols = bytes((index * 97 + 13) & 0xFF for index in range(symbol_count))
    frame = encode_frame(FIXED_TABLE, symbols)
    header = parse_header(frame)
    payload_bytes = header.payload_len
    diagnostic_times: list[float] = []
    baseline_times: list[float] = []
    for index in range(repeats):
        if index % 2 == 0:
            started = time.perf_counter()
            diagnostic = decode_frame(frame, FIXED_TABLE)
            diagnostic_times.append(time.perf_counter() - started)
            started = time.perf_counter()
            baseline = _baseline_decode(frame, FIXED_TABLE)
            baseline_times.append(time.perf_counter() - started)
        else:
            started = time.perf_counter()
            baseline = _baseline_decode(frame, FIXED_TABLE)
            baseline_times.append(time.perf_counter() - started)
            started = time.perf_counter()
            diagnostic = decode_frame(frame, FIXED_TABLE)
            diagnostic_times.append(time.perf_counter() - started)
        if diagnostic != symbols or baseline != symbols:
            raise RuntimeError("throughput roundtrip mismatch")
    diagnostic_best = min(diagnostic_times)
    baseline_best = min(baseline_times)
    mib = 1024.0 * 1024.0
    return {
        "symbol_count": symbol_count,
        "payload_bytes": payload_bytes,
        "repeats": repeats,
        "diagnostic_best_seconds": diagnostic_best,
        "baseline_best_seconds": baseline_best,
        "diagnostic_mib_per_second": payload_bytes / diagnostic_best / mib,
        "baseline_mib_per_second": payload_bytes / baseline_best / mib,
        "throughput_ratio": baseline_best / diagnostic_best,
        "diagnostic_times_seconds": diagnostic_times,
        "baseline_times_seconds": baseline_times,
    }


def _memory_probe(symbol_count: int = 16_000_000) -> dict[str, object]:
    symbols = bytes(range(256)) * (symbol_count // 256)
    actual_symbols = len(symbols)
    frame = encode_frame(FIXED_TABLE, symbols)
    frame_bytes = len(frame)
    temp_root = REPO_ROOT / ".tmp"
    temp_root.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=temp_root) as tmp:
        root = Path(tmp)
        table_path = root / "table.json"
        frame_path = root / "stream.bin"
        output_path = root / "output.bin"
        table_path.write_text(json.dumps(FIXED_TABLE_ENTRIES), encoding="utf-8")
        frame_path.write_bytes(frame)
        expected_hash = hashlib.sha256(symbols).hexdigest()
        del frame, symbols
        gc.collect()
        completed = subprocess.run(
            [
                sys.executable,
                "-m",
                "bitcodetable",
                "decode",
                "--table",
                str(table_path),
                "--input",
                str(frame_path),
                "--output",
                str(output_path),
            ],
            cwd=str(REPO_ROOT),
            text=True,
            capture_output=True,
            timeout=10,
            check=False,
        )
        restored_exactly = (
            output_path.exists()
            and output_path.stat().st_size == actual_symbols
            and hashlib.sha256(output_path.read_bytes()).hexdigest() == expected_hash
        )
    child_peak = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
    parent_peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return {
        "symbol_count": actual_symbols,
        "stream_bytes": frame_bytes,
        "cli_returncode": completed.returncode,
        "cli_stderr": completed.stderr.strip(),
        "child_peak_rss_kib": child_peak,
        "parent_peak_rss_kib": parent_peak,
        "limit_kib": MEMORY_LIMIT_KIB,
        "within_limit": child_peak <= MEMORY_LIMIT_KIB,
        "restored_exactly": restored_exactly,
    }


def evaluate(repeats: int = 3, memory_symbols: int = 16_000_000) -> dict[str, object]:
    started = time.perf_counter()
    rng = random.Random(0x20261210)
    legal = _legal_streams()
    anomalies = (
        _named_table_cases()
        + _random_table_cases(rng)
        + _truncated_cases(rng)
        + _frame_cases()
    )
    results = [_execute_case(case) for case in anomalies]
    accurate = sum(1 for result in results if result["ok"])
    max_anomaly = max((float(result["elapsed_seconds"]) for result in results), default=0.0)
    throughput = _throughput(repeats=repeats)
    memory = _memory_probe(memory_symbols)
    gates = {
        "localization_accuracy_100_percent": accurate == len(results),
        "legal_consistency_100_percent": legal["agreement_rate"] == 1.0,
        "anomaly_under_2_seconds": max_anomaly <= ANOMALY_LIMIT_SECONDS,
        "throughput_ratio_at_least_85_percent": (
            float(throughput["throughput_ratio"]) >= THROUGHPUT_MIN_RATIO
        ),
        "memory_under_128_mib": bool(
            memory["within_limit"]
            and memory["cli_returncode"] == 0
            and memory["restored_exactly"]
        ),
    }
    return {
        "schema": "bitcodetable.acceptance-report/v1",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "python": sys.version.split()[0],
        "elapsed_seconds": time.perf_counter() - started,
        "requirements": {
            "legal_consistency_rate": 1.0,
            "anomaly_localization_accuracy": 1.0,
            "anomaly_max_seconds_limit": ANOMALY_LIMIT_SECONDS,
            "legal_throughput_min_ratio": THROUGHPUT_MIN_RATIO,
            "memory_limit_kib": MEMORY_LIMIT_KIB,
        },
        "summary": {
            "localization_total": len(results),
            "localization_accurate": accurate,
            "localization_accuracy": accurate / len(results) if results else 1.0,
            "max_anomaly_seconds": max_anomaly,
            "legal": legal,
            "throughput": throughput,
            "memory": memory,
        },
        "gates": gates,
        "passed": all(gates.values()),
        "anomaly_cases": results,
    }


def _print_report(report: dict[str, object]) -> None:
    summary = report["summary"]
    gates = report["gates"]
    legal = summary["legal"]
    throughput = summary["throughput"]
    memory = summary["memory"]
    print("=" * 72)
    print("bitcodetable diagnostic-load acceptance report")
    print("=" * 72)
    print(
        f"legal agreement    : {legal['symbols_matched']}/{legal['symbols_total']} "
        f"({legal['agreement_rate']:.2%})"
    )
    print(
        f"localization       : {summary['localization_accurate']}/"
        f"{summary['localization_total']} ({summary['localization_accuracy']:.2%}); "
        f"max {summary['max_anomaly_seconds'] * 1000:.3f} ms"
    )
    print(
        f"throughput         : diagnostic {throughput['diagnostic_mib_per_second']:.2f} MiB/s, "
        f"baseline {throughput['baseline_mib_per_second']:.2f} MiB/s, "
        f"ratio {throughput['throughput_ratio']:.2f}x"
    )
    print(
        f"memory             : {memory['child_peak_rss_kib']} KiB "
        f"(limit {memory['limit_kib']} KiB)"
    )
    print("-" * 72)
    for name, passed in gates.items():
        print(f"[{'PASS' if passed else 'FAIL'}] {name}")
    print("=" * 72)
    print("ACCEPTANCE", "PASSED" if report["passed"] else "FAILED")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--memory-symbols", type=int, default=16_000_000)
    parser.add_argument("--report", type=Path)
    parser.add_argument(
        "--quick",
        action="store_true",
        help="Use a smaller throughput workload for a fast smoke run.",
    )
    args = parser.parse_args(argv)
    if args.quick:
        report = evaluate(repeats=1, memory_symbols=1_000_000)
    else:
        report = evaluate(repeats=args.repeats, memory_symbols=args.memory_symbols)
    _print_report(report)
    if args.report is not None:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(
            json.dumps(report, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())


