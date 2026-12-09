"""SLO acceptance benchmark for the string-table offset precheck mode.

The benchmark exercises the exact acceptance criteria from the task:

* ``oob_accesses == 0`` -- every precheck-mode payload range goes through an
  instrumented ``CheckedBuffer``; corrupt campaigns must never submit an
  out-of-range slice.
* ``legal_read_rate == 1.0`` -- every unaffected/legal entry of every
  campaign table is read back byte-exact (and a medium healthy corpus is
  checked exhaustively).
* ``localization_accuracy == 1.0`` -- each injected reverse/OOB fault is
  located with the exact ``(code, index)`` set, cross-checked against an
  independent brute-force oracle over hundreds of random mutations.
* ``throughput_ratio >= 0.85`` -- best-of repeated random reads of the
  precheck reader versus the unchecked baseline on the same index stream.
* ``peak_memory <= 256 MiB`` -- conservative max of tracemalloc peak and
  process ``ru_maxrss``.

Exit code is non-zero if any gate fails.  Use ``--quick`` for a fast local
smoke run; the defaults are the full acceptance scale.
"""

from __future__ import annotations

import argparse
import gc
import random
import resource
import sys
import time
import tracemalloc
from array import array
from dataclasses import dataclass, field
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from stringtable import (  # noqa: E402
    BaselineStringTable,
    CheckedBuffer,
    PrecheckedStringTable,
    StringTableBuilder,
    StringTableDefectError,
    precheck_offsets,
)

MiB = 1024 * 1024
THROUGHPUT_RATIO_LIMIT = 0.85
MEMORY_LIMIT_MIB = 256
MEMORY_LIMIT_BYTES = MEMORY_LIMIT_MIB * MiB

ALPHABET = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-"


def build_ascii_corpus(
    count: int,
    seed: int,
    *,
    min_len: int = 64,
    max_len: int = 320,
    retain_strings: bool = True,
    zero_copy: bool = False,
) -> tuple[list[bytes] | None, bytes | bytearray, array, list[int]]:
    """Build a deterministic packed string table with wide inter-entry gaps."""

    rng = random.Random(seed)
    # A fixed ASCII pattern rotated per entry: content stays text-like and
    # deterministic while payload assembly runs at C speed (slicing/repeat).
    pattern = "".join(rng.choice(ALPHABET) for _ in range(4096)).encode("ascii")
    builder = StringTableBuilder()
    strings: list[bytes] | None = [] if retain_strings else None
    lengths: list[int] = []
    for index in range(count):
        length = rng.randint(min_len, max_len)
        prefix = f"str-{index:09d}-".encode("ascii")
        body_len = max(0, length - len(prefix))
        shift = (index * 2654435761) & 4095
        body = (pattern[shift:] + pattern)[:body_len]
        text = prefix + body
        builder.add(text)
        lengths.append(len(text))
        if strings is not None:
            strings.append(text)
    if zero_copy:
        payload_buffer, offset_buffer = builder.build_buffers()
        return None, payload_buffer, offset_buffer, lengths
    data, offsets = builder.build()
    return strings, data, offsets, lengths


def oracle_findings(data_size: int, offsets) -> set[tuple[str, int]]:
    """Independent brute-force specification checker.

    Written as straightforward per-entry loops (separate code path from the
    streaming validator) and used as the localization cross-check oracle.
    """

    found: set[tuple[str, int]] = set()
    values = [int(value) for value in offsets]
    count = len(values)
    for i in range(count):
        if values[i] < 0 or values[i] > data_size:
            found.add(("offset_out_of_bounds", i))
    for i in range(1, count):
        if values[i] < values[i - 1]:
            found.add(("reversed_offset", i))
    for i in range(count):
        end = values[i + 1] if i + 1 < count else data_size
        if end > data_size:
            found.add(("range_out_of_bounds", i))
    return found


@dataclass
class CampaignResult:
    trials: int = 0
    exact_matches: int = 0
    legal_total: int = 0
    legal_ok: int = 0
    oob_accesses: int = 0
    oracle_trials: int = 0
    oracle_agreements: int = 0
    scenario_counts: dict[str, int] = field(default_factory=dict)
    mismatches: list[str] = field(default_factory=list)

    @property
    def localization_accuracy(self) -> float:
        return self.exact_matches / self.trials if self.trials else 0.0

    @property
    def legal_read_rate(self) -> float:
        return self.legal_ok / self.legal_total if self.legal_total else 0.0

    @property
    def oracle_accuracy(self) -> float:
        return self.oracle_agreements / self.oracle_trials if self.oracle_trials else 0.0


def run_fault_campaign(
    *, trials: int = 120, n: int = 500, seed: int = 20261210, oracle_trials: int = 300
) -> CampaignResult:
    """Inject isolated reverse/OOB faults and score all three quality KPIs."""

    rng = random.Random(seed)
    strings, data, offsets, lengths = build_ascii_corpus(
        n, seed=seed, min_len=48, max_len=220
    )
    assert strings is not None
    result = CampaignResult()

    for trial in range(trials):
        scenario = rng.choices(
            ["reverse", "truncate", "overflow"], weights=[4, 3, 3], k=1
        )[0]
        result.scenario_counts[scenario] = result.scenario_counts.get(scenario, 0) + 1
        mutated = array("Q", offsets)
        expected: set[tuple[str, int]] = set()

        if scenario == "reverse":
            victim = rng.randrange(3, n - 2)
            mutated[victim] = mutated[victim - 1] - 1
            expected = {("reversed_offset", victim)}
            used_data, used_size, table_offsets = data, len(data), mutated
        elif scenario == "truncate":
            victim = rng.randrange(0, n - 1)
            cut = int(offsets[victim]) + rng.randrange(1, lengths[victim])
            used_data = data[:cut]
            used_size = cut
            table_offsets = offsets
            expected = {
                ("range_out_of_bounds", i) for i in range(victim, n - 1)
            } | {
                ("offset_out_of_bounds", i) for i in range(victim + 1, n)
            }
        else:
            victim = rng.randrange(1, n - 2)
            mutated[victim] = len(data) + rng.randrange(1, 1000)
            expected = {
                ("offset_out_of_bounds", victim),
                ("reversed_offset", victim + 1),
                ("range_out_of_bounds", victim - 1),
            }
            used_data, used_size, table_offsets = data, len(data), mutated

        report = precheck_offsets(used_size, table_offsets)
        result.trials += 1
        if report.location_keys() == expected:
            result.exact_matches += 1
        else:
            result.mismatches.append(
                f"[{scenario}#{trial}] expected={sorted(expected)} "
                f"got={sorted(report.location_keys())}"
            )

        guard = CheckedBuffer(used_data)
        reader = PrecheckedStringTable(
            used_data, table_offsets, report=report, buffer=guard
        )
        blocked = report.blocked_indices()
        for index in range(n):
            if index in blocked:
                try:
                    reader.get_bytes(index)
                except StringTableDefectError:
                    pass
                except Exception as exc:  # pragma: no cover - diagnostic
                    result.mismatches.append(
                        f"[{scenario}#{trial}] blocked index {index} raised "
                        f"unexpected {type(exc).__name__}: {exc}"
                    )
                else:
                    result.mismatches.append(
                        f"[{scenario}#{trial}] blocked index {index} was served"
                    )
            else:
                result.legal_total += 1
                try:
                    actual = bytes(reader.get_bytes(index))
                except Exception as exc:  # pragma: no cover - diagnostic
                    result.mismatches.append(
                        f"[{scenario}#{trial}] legal index {index} raised "
                        f"{type(exc).__name__}: {exc}"
                    )
                    continue
                if actual == strings[index]:
                    result.legal_ok += 1
                else:
                    result.mismatches.append(
                        f"[{scenario}#{trial}] misread legal index {index}: "
                        f"got {actual[:24]!r} want {strings[index][:24]!r}"
                    )
        result.oob_accesses += guard.oob_attempts

    # Random-mutation cross-check against the independent oracle.
    oracle_rng = random.Random(seed + 1)
    for _ in range(oracle_trials):
        n2 = oracle_rng.randrange(20, 220)
        _strings2, data2, offsets2, _lengths2 = build_ascii_corpus(
            n2, seed=oracle_rng.randrange(1, 10**9), min_len=24, max_len=120,
            retain_strings=False,
        )
        kind = oracle_rng.randrange(3)
        mutated2 = list(offsets2)
        size2 = len(data2)
        if kind == 0:  # random offset corruption
            pos = oracle_rng.randrange(n2)
            mutated2[pos] = oracle_rng.randrange(-5, size2 + 40)
        elif kind == 1:  # swap two offsets
            a = oracle_rng.randrange(n2)
            b = oracle_rng.randrange(n2)
            mutated2[a], mutated2[b] = mutated2[b], mutated2[a]
        else:  # truncate payload
            size2 = oracle_rng.randrange(0, len(data2) + 1)
            data2 = data2[:size2]
        got = precheck_offsets(size2, mutated2).location_keys()
        want = oracle_findings(size2, mutated2)
        result.oracle_trials += 1
        if got == want:
            result.oracle_agreements += 1
        else:
            result.mismatches.append(
                f"[oracle] got={sorted(got)} want={sorted(want)} "
                f"size={size2} offsets={mutated2[:12]}"
            )
    return result


def healthy_exhaustive_check(count: int = 2000, seed: int = 555) -> tuple[int, int]:
    """Read every entry of a healthy table through the precheck reader."""

    strings, data, offsets, _lengths = build_ascii_corpus(
        count, seed=seed, min_len=32, max_len=160
    )
    assert strings is not None
    reader = PrecheckedStringTable(data, offsets)
    ok = 0
    for index, expected in enumerate(strings):
        if bytes(reader.get_bytes(index)) == expected:
            ok += 1
    return ok, count


@dataclass
class ThroughputResult:
    reads: int
    trials: int
    baseline_best_s: float
    precheck_best_s: float
    precheck_scan_best_s: float
    ratio: float
    e2e_ratio: float
    baseline_ops_s: float
    pre_ops_s: float
    checksum_match: bool


def measure_throughput(
    *, count: int = 120_000, seed: int = 99, reads: int = 1_500_000, trials: int = 7
) -> ThroughputResult:
    """Compare best-of-trial random read throughput: baseline vs precheck mode."""

    _strings, data, offsets, _lengths = build_ascii_corpus(
        count, seed=seed, min_len=64, max_len=320, retain_strings=False
    )
    index_rng = random.Random(20261210)
    indices = array("I", (index_rng.randrange(count) for _ in range(reads)))

    baseline = BaselineStringTable(data, offsets)
    report = precheck_offsets(len(data), offsets)
    prechecked = PrecheckedStringTable(data, offsets, report=report)

    # Warm caches and JIT-ish paths on both readers.
    for warm in range(20_000):
        pos = warm % reads
        baseline.get_bytes(indices[pos])
        prechecked.get_bytes(indices[pos])

    def run_trial(reader) -> tuple[float, int]:
        gc.collect()
        start = time.perf_counter()
        checksum = 0
        for index in indices:
            chunk = reader.get_bytes(index)
            checksum = (checksum * 131 + len(chunk) + chunk[0]) & 0xFFFFFFFFFFFFFFFF
        return time.perf_counter() - start, checksum

    baseline_times: list[float] = []
    pre_times: list[float] = []
    baseline_checksum = pre_checksum = 0
    for trial in range(trials):
        if trial % 2 == 0:  # alternate measurement order to share contention fairly
            base_dt, baseline_checksum = run_trial(baseline)
            pre_dt, pre_checksum = run_trial(prechecked)
        else:
            pre_dt, pre_checksum = run_trial(prechecked)
            base_dt, baseline_checksum = run_trial(baseline)
        baseline_times.append(base_dt)
        pre_times.append(pre_dt)

    scan_times: list[float] = []
    for _ in range(10):
        start = time.perf_counter()
        precheck_offsets(len(data), offsets)
        scan_times.append(time.perf_counter() - start)

    baseline_best = min(baseline_times)
    pre_best = min(pre_times)
    scan_best = min(scan_times)
    ratio = baseline_best / pre_best
    e2e_ratio = baseline_best / (pre_best + scan_best)
    return ThroughputResult(
        reads=reads,
        trials=trials,
        baseline_best_s=baseline_best,
        precheck_best_s=pre_best,
        precheck_scan_best_s=scan_best,
        ratio=ratio,
        e2e_ratio=e2e_ratio,
        baseline_ops_s=reads / baseline_best,
        pre_ops_s=reads / pre_best,
        checksum_match=baseline_checksum == pre_checksum,
    )


@dataclass
class MemoryResult:
    count: int
    payload_bytes: int
    tracemalloc_peak: int
    rss_max: int
    conservative_peak: int


def measure_memory(*, count: int = 500_000, seed: int = 31337, read_pass: int = 100_000) -> MemoryResult:
    """Measure the precheck reader footprint on a large packed table."""

    gc.collect()
    tracemalloc.start()
    _strings, data, offsets, _lengths = build_ascii_corpus(
        count,
        seed=seed,
        min_len=96,
        max_len=224,
        retain_strings=False,
        zero_copy=True,
    )
    report = precheck_offsets(len(data), offsets)
    reader = PrecheckedStringTable(data, offsets, report=report)
    rng = random.Random(5)
    accumulated = 0
    for _ in range(read_pass):
        chunk = reader.get_bytes(rng.randrange(count))
        accumulated += len(chunk)
    _, py_peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    gc.collect()
    rss_max_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    rss_max = rss_max_kb * 1024
    return MemoryResult(
        count=count,
        payload_bytes=len(data),
        tracemalloc_peak=py_peak,
        rss_max=rss_max,
        conservative_peak=max(py_peak, rss_max),
    )


def _mb(num_bytes: int) -> str:
    return f"{num_bytes / MiB:,.1f} MiB"


def run_all(*, quick: bool = False) -> int:
    if quick:
        campaign = run_fault_campaign(trials=30, n=120, oracle_trials=60)
        healthy_ok, healthy_total = healthy_exhaustive_check(count=300)
        throughput = measure_throughput(count=20_000, reads=200_000, trials=3)
        memory = measure_memory(count=40_000, read_pass=20_000)
    else:
        campaign = run_fault_campaign()
        healthy_ok, healthy_total = healthy_exhaustive_check()
        throughput = measure_throughput()
        memory = measure_memory()

    print("=" * 72)
    print("String-table offset precheck - SLO acceptance report")
    print("=" * 72)
    print(f"fault campaign          : {campaign.trials} injected faults "
          f"{campaign.scenario_counts}")
    print(f"oracle cross-check      : {campaign.oracle_agreements}/"
          f"{campaign.oracle_trials} exact agreements "
          f"({campaign.oracle_accuracy:.2%})")
    print("-" * 72)
    print(f"out-of-bounds accesses  : {campaign.oob_accesses}  (target 0)")
    print(f"legal read rate (camp.) : {campaign.legal_ok}/{campaign.legal_total} "
          f"= {campaign.legal_read_rate:.4%} (target 100%)")
    print(f"healthy exhaustive read : {healthy_ok}/{healthy_total} "
          f"= {healthy_ok / healthy_total:.4%} (target 100%)")
    print(f"localization accuracy   : {campaign.exact_matches}/{campaign.trials} "
          f"= {campaign.localization_accuracy:.4%} (target 100%)")
    print("-" * 72)
    print(f"throughput workload     : {throughput.reads:,} random reads x "
          f"{throughput.trials} best-of trials")
    print(f"baseline best time      : {throughput.baseline_best_s:.4f} s "
          f"({throughput.baseline_ops_s:,.0f} reads/s)")
    print(f"precheck read best time : {throughput.precheck_best_s:.4f} s "
          f"({throughput.pre_ops_s:,.0f} reads/s)")
    print(f"precheck scan once      : {throughput.precheck_scan_best_s * 1000:.2f} ms")
    print(f"read throughput ratio   : {throughput.ratio:.2%} "
          f"(target >= {THROUGHPUT_RATIO_LIMIT:.0%})")
    print(f"e2e ratio incl. scan    : {throughput.e2e_ratio:.2%}")
    print(f"checksum equivalence    : {throughput.checksum_match}")
    print("-" * 72)
    print(f"memory scenario         : {memory.count:,} strings, "
          f"payload {_mb(memory.payload_bytes)}")
    print(f"tracemalloc peak        : {_mb(memory.tracemalloc_peak)}")
    print(f"process ru_maxrss       : {_mb(memory.rss_max)}")
    print(f"conservative peak       : {_mb(memory.conservative_peak)} "
          f"(limit {MEMORY_LIMIT_MIB} MiB)")
    print("=" * 72)

    failures: list[str] = []
    if campaign.oob_accesses != 0:
        failures.append(f"out-of-bounds accesses = {campaign.oob_accesses} (must be 0)")
    if campaign.legal_read_rate != 1.0:
        failures.append(
            f"campaign legal read rate {campaign.legal_read_rate:.4%} < 100%"
        )
    if healthy_ok != healthy_total:
        failures.append(f"healthy exhaustive reads {healthy_ok}/{healthy_total}")
    if campaign.localization_accuracy != 1.0:
        failures.append(
            f"localization accuracy {campaign.localization_accuracy:.4%} < 100%"
        )
    if campaign.oracle_accuracy != 1.0:
        failures.append(
            f"oracle agreement {campaign.oracle_accuracy:.4%} < 100%"
        )
    if not throughput.checksum_match:
        failures.append("baseline/precheck read checksums differ")
    if throughput.ratio < THROUGHPUT_RATIO_LIMIT:
        failures.append(
            f"throughput ratio {throughput.ratio:.2%} < "
            f"{THROUGHPUT_RATIO_LIMIT:.0%}"
        )
    if memory.conservative_peak > MEMORY_LIMIT_BYTES:
        failures.append(
            f"peak memory {_mb(memory.conservative_peak)} > {MEMORY_LIMIT_MIB} MiB"
        )
    if campaign.mismatches:
        failures.append(
            f"{len(campaign.mismatches)} campaign diagnostic mismatch(es); "
            f"first: {campaign.mismatches[0]}"
        )

    if failures:
        print("SLO VIOLATIONS:")
        for failure in failures:
            print(f"  - {failure}")
        if campaign.mismatches:
            print("\nFirst campaign diagnostics:")
            for line in campaign.mismatches[:12]:
                print(f"  {line}")
        return 1
    print("All SLOs satisfied: OOB=0, legal reads=100%, localization=100%, "
          f"ratio={throughput.ratio:.2%} >= 85%, memory="
          f"{_mb(memory.conservative_peak)} <= 256 MiB.")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--quick", action="store_true",
        help="smaller workloads for a fast smoke run (not the acceptance scale)",
    )
    args = parser.parse_args(argv)
    return run_all(quick=args.quick)


if __name__ == "__main__":
    sys.exit(main())
