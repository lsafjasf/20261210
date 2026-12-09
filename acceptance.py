"""Acceptance harness for SST partial-fault isolation mode.

Verifies:
  * fault location accuracy 100% and explicit affected-scope reporting
  * healthy block read rate 100%
  * no unverified data returned
  * query memory <= 512 MiB
  * scan volume increase <= 15% vs baseline
  * throughput >= 80% of baseline

Usage: python3 acceptance.py [--quick]
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import random
import resource
import shutil
import statistics
import subprocess
import sys
import tempfile
import time

import sst

HERE = os.path.dirname(os.path.abspath(__file__))

THRESHOLDS = {
    "healthy_block_read_rate": 1.0,
    "fault_location_accuracy": 1.0,
    "memory_limit_mib": 512,
    "scan_volume_ratio_max": 1.15,
    "throughput_ratio_min": 0.80,
}

FULL_PARAMS = {
    "quick": False,
    "fault_trials": 120,
    "fault_items_per_file": 4000,
    "performance_records": 200000,
    "performance_value_size": 128,
    "performance_runs": 5,
    "memory_records": 500000,
    "memory_value_size": 256,
}

QUICK_PARAMS = {
    "quick": True,
    "fault_trials": 24,
    "fault_items_per_file": 1200,
    "performance_records": 20000,
    "performance_value_size": 96,
    "performance_runs": 3,
    "memory_records": 80000,
    "memory_value_size": 192,
}

FAULT_KINDS = [
    sst.REASON_PAYLOAD_CHECKSUM,
    sst.REASON_HEADER_CHECKSUM,
    sst.REASON_UNREADABLE,
    sst.REASON_BAD_MAGIC,
]


class RegionFaultyFile:
    """File wrapper raising OSError when a read overlaps the fault region."""

    def __init__(self, path, fault_start, fault_end):
        self._fh = open(path, "rb")
        self.fault_start = fault_start
        self.fault_end = fault_end

    def seek(self, pos, whence=os.SEEK_SET):
        return self._fh.seek(pos, whence)

    def tell(self):
        return self._fh.tell()

    def read(self, n=-1):
        pos = self._fh.tell()
        end = pos + (n if n >= 0 else 1 << 60)
        if pos < self.fault_end and end > self.fault_start:
            raise OSError("simulated unreadable region")
        return self._fh.read(n)

    def close(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def really_close(self):
        self._fh.close()


def gen_items(count, value_size, prefix="key"):
    for i in range(count):
        yield (f"{prefix}{i:010d}".encode(), bytes([(i * 7) % 251]) * value_size)


def flip_byte(path, offset):
    with open(path, "r+b") as fh:
        fh.seek(offset)
        orig = fh.read(1)
        fh.seek(offset)
        fh.write(bytes([orig[0] ^ 0xFF]))


def inject_fault(path, meta, kind):
    """Corrupt one block; return a file object factory for the scan."""
    if kind == sst.REASON_PAYLOAD_CHECKSUM:
        flip_byte(path, meta.offset + sst.HEADER_SIZE + 3)
    elif kind == sst.REASON_HEADER_CHECKSUM:
        flip_byte(path, meta.offset + 16)  # header_crc field
    elif kind == sst.REASON_BAD_MAGIC:
        with open(path, "r+b") as fh:
            fh.seek(meta.offset)
            fh.write(b"XXXX")
    elif kind == sst.REASON_UNREADABLE:
        pass  # handled via faulty file object below
    else:
        raise ValueError(kind)
    if kind == sst.REASON_UNREADABLE:
        faulty = RegionFaultyFile(path, meta.offset, meta.offset + meta.size)
        return faulty
    return None


def run_fault_trials(workdir, params):
    rng = random.Random(20261210)
    trials = params["fault_trials"]
    items_per_file = params["fault_items_per_file"]
    reason_counts = {kind: 0 for kind in FAULT_KINDS}
    location_correct = 0
    scope_correct = 0
    explicit_fault_reports = 0
    healthy_blocks_expected = 0
    healthy_blocks_served = 0
    leaks = 0

    for trial in range(trials):
        path = os.path.join(workdir, f"fault-{trial}.sst")
        items = list(gen_items(items_per_file, 512, prefix=f"k{trial:04d}-"))
        index = sst.SSTWriter(path).write(iter(items))
        kind = FAULT_KINDS[trial % len(FAULT_KINDS)]
        meta = index[rng.randrange(len(index))]
        fileobj = inject_fault(path, meta, kind)
        try:
            reader = sst.SSTReader(path, fileobj=fileobj) if fileobj else sst.SSTReader(path)
            result = reader.scan("isolation")
        finally:
            if fileobj:
                fileobj.really_close()

        reason_counts[kind] += 1
        if len(result.faults) == 1:
            fault = result.faults[0]
            if fault.block_id == meta.block_id and fault.reason == kind:
                location_correct += 1
            if fault.affected_range == (meta.first_key, meta.last_key):
                scope_correct += 1
            if fault.first_key is not None and fault.last_key is not None:
                explicit_fault_reports += 1
            lo, hi = fault.affected_range
            for key, _value in result.records:
                if lo <= key <= hi:
                    leaks += 1
        healthy_blocks_expected += len(index) - 1
        healthy_blocks_served += result.stats.blocks_served
        os.remove(path)

    return {
        "trials": trials,
        "reason_counts": {k: v for k, v in reason_counts.items() if v},
        "location_correct": location_correct,
        "location_accuracy": location_correct / trials,
        "scope_correct": scope_correct,
        "scope_accuracy": scope_correct / trials,
        "explicit_fault_reports": explicit_fault_reports,
        "healthy_blocks_expected": healthy_blocks_expected,
        "healthy_blocks_served": healthy_blocks_served,
        "healthy_block_read_rate": (
            healthy_blocks_served / healthy_blocks_expected
            if healthy_blocks_expected else 1.0
        ),
        "unverified_record_leaks": leaks,
    }


def _fingerprint(records):
    digest = hashlib.sha1()
    for key, value in records:
        digest.update(key)
        digest.update(value)
    return digest.hexdigest()


def run_performance(workdir, params):
    path = os.path.join(workdir, "perf.sst")
    record_count = params["performance_records"]
    sst.SSTWriter(path).write(gen_items(record_count, params["performance_value_size"]))
    reader = sst.SSTReader(path)

    baseline_times, isolated_times = [], []
    baseline_bytes = isolated_bytes = 0
    baseline_fp = isolated_fp = None
    for _ in range(params["performance_runs"]):
        start = time.perf_counter()
        base = reader.scan("baseline")
        baseline_times.append(time.perf_counter() - start)
        baseline_bytes = base.stats.bytes_read
        baseline_fp = _fingerprint(base.records)
        del base
    for _ in range(params["performance_runs"]):
        start = time.perf_counter()
        iso = reader.scan("isolation")
        isolated_times.append(time.perf_counter() - start)
        isolated_bytes = iso.stats.bytes_read
        isolated_fp = _fingerprint(iso.records)
        del iso

    base_median = statistics.median(baseline_times)
    iso_median = statistics.median(isolated_times)
    os.remove(path)
    return {
        "record_count": record_count,
        "value_size_bytes": params["performance_value_size"],
        "runs": params["performance_runs"],
        "baseline_median_elapsed_ms": base_median * 1000,
        "isolated_median_elapsed_ms": iso_median * 1000,
        "baseline_records_per_second": record_count / base_median,
        "isolated_records_per_second": record_count / iso_median,
        "throughput_ratio_isolated_over_baseline": base_median / iso_median,
        "baseline_scan_bytes": baseline_bytes,
        "isolated_scan_bytes": isolated_bytes,
        "scan_volume_ratio_isolated_over_baseline": (
            isolated_bytes / baseline_bytes if baseline_bytes else 1.0
        ),
        "baseline_run_elapsed_ms": [t * 1000 for t in baseline_times],
        "isolated_run_elapsed_ms": [t * 1000 for t in isolated_times],
        "consumer_fingerprints_match": baseline_fp == isolated_fp,
    }


def memory_probe(record_count, value_size):
    """Build a large SST, inject one fault, stream-scan it, report peak RSS."""
    workdir = tempfile.mkdtemp(prefix="sst-memprobe-")
    try:
        path = os.path.join(workdir, "memory.sst")
        index = sst.SSTWriter(path).write(gen_items(record_count, value_size))
        fault_meta = index[len(index) // 2]
        inject_fault(path, fault_meta, sst.REASON_PAYLOAD_CHECKSUM)

        reader = sst.SSTReader(path)
        digest = hashlib.sha1()
        records_scanned = 0
        verified_blocks = 0
        fault_block_ids = []
        bytes_read = 0
        for kind, payload in reader.iter_scan("isolation"):
            if kind == "fault":
                fault_block_ids.append(payload.block_id)
                continue
            _meta, records, nbytes = payload
            verified_blocks += 1
            bytes_read += nbytes
            for key, value in records:
                digest.update(key)
                digest.update(value)
            records_scanned += len(records)
        peak_kib = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return {
            "fault_block_ids": fault_block_ids,
            "fault_count": len(fault_block_ids),
            "file_size_bytes": os.path.getsize(path),
            "memory_limit_mib": THRESHOLDS["memory_limit_mib"],
            "peak_rss_kib": peak_kib,
            "peak_rss_mib": peak_kib / 1024.0,
            "record_count_built": record_count,
            "records_scanned": records_scanned,
            "value_size_bytes": value_size,
            "verified_blocks": verified_blocks,
            "scan_bytes_read": bytes_read,
            "fingerprint": digest.hexdigest(),
            "within_memory_limit": peak_kib <= THRESHOLDS["memory_limit_mib"] * 1024,
        }
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


def evaluate(fault_isolation, performance, memory):
    checks = {
        "healthy_block_read_rate_100pct": (
            fault_isolation["healthy_block_read_rate"]
            >= THRESHOLDS["healthy_block_read_rate"]
        ),
        "fault_location_accuracy_100pct": (
            fault_isolation["location_accuracy"] >= THRESHOLDS["fault_location_accuracy"]
        ),
        "fault_scope_accuracy_100pct": fault_isolation["scope_accuracy"] >= 1.0,
        "no_unverified_data_returned": fault_isolation["unverified_record_leaks"] == 0,
        "memory_within_512_mib": memory["within_memory_limit"],
        "scan_volume_increase_within_15pct": (
            performance["scan_volume_ratio_isolated_over_baseline"]
            <= THRESHOLDS["scan_volume_ratio_max"]
        ),
        "throughput_at_least_80pct_baseline": (
            performance["throughput_ratio_isolated_over_baseline"]
            >= THRESHOLDS["throughput_ratio_min"]
        ),
    }
    return checks, all(checks.values())


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--quick", action="store_true", help="run reduced workload")
    parser.add_argument("--memory-probe-only", action="store_true",
                        help=argparse.SUPPRESS)
    parser.add_argument("--records", type=int, default=0, help=argparse.SUPPRESS)
    parser.add_argument("--value-size", type=int, default=0, help=argparse.SUPPRESS)
    args = parser.parse_args(argv)

    if args.memory_probe_only:
        print(json.dumps(memory_probe(args.records, args.value_size)))
        return 0

    params = dict(QUICK_PARAMS if args.quick else FULL_PARAMS)
    print("Running SST partial-fault isolation acceptance...")

    workdir = tempfile.mkdtemp(prefix="sst-acceptance-")
    try:
        fault_isolation = run_fault_trials(workdir, params)
        performance = run_performance(workdir, params)
    finally:
        shutil.rmtree(workdir, ignore_errors=True)

    probe = subprocess.run(
        [sys.executable, os.path.abspath(__file__), "--memory-probe-only",
         "--records", str(params["memory_records"]),
         "--value-size", str(params["memory_value_size"])],
        capture_output=True, text=True, check=True,
    )
    memory = json.loads(probe.stdout)

    checks, passed = evaluate(fault_isolation, performance, memory)
    report = {
        "uid": "4-0080",
        "generated_at_epoch": time.time(),
        "parameters": params,
        "fault_isolation": fault_isolation,
        "performance": performance,
        "memory": memory,
        "thresholds": THRESHOLDS,
        "checks": checks,
        "passed": passed,
    }

    artifacts = os.path.join(HERE, "artifacts")
    os.makedirs(artifacts, exist_ok=True)
    name = "sst-isolation-acceptance-quick.json" if params["quick"] else "sst-isolation-acceptance.json"
    out_path = os.path.join(artifacts, name)
    with open(out_path, "w") as fh:
        json.dump(report, fh, indent=2)

    fi = fault_isolation
    perf = performance
    print(
        f"Fault trials: {fi['trials']}; location accuracy "
        f"{fi['location_accuracy']:.2%}; healthy read rate "
        f"{fi['healthy_block_read_rate']:.2%}; leaks {fi['unverified_record_leaks']}"
    )
    print(
        f"Performance: throughput ratio "
        f"{perf['throughput_ratio_isolated_over_baseline']:.3f} (limit >= "
        f"{THRESHOLDS['throughput_ratio_min']:.3f}); scan volume ratio "
        f"{perf['scan_volume_ratio_isolated_over_baseline']:.3f} (limit <= "
        f"{THRESHOLDS['scan_volume_ratio_max']:.3f})"
    )
    print(
        f"Memory probe: peak RSS {memory['peak_rss_mib']:.1f} MiB (limit "
        f"{memory['memory_limit_mib']} MiB); scanned {memory['records_scanned']} records"
    )
    print(f"Wrote {out_path}")
    print("ACCEPTANCE PASSED" if passed else "ACCEPTANCE FAILED")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
