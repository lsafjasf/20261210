"""Benchmark for the compatibility layer acceptance budgets."""

import resource
import sys
import time
import zlib
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from compat_layer import CompatLayer, DictionaryRegistry  # noqa: E402
from tests.test_compat_layer import (  # noqa: E402
    VERSIONS,
    make_dictionary,
    make_payload,
)

BATCH = 4000
PAYLOAD_SIZE = 8192
THROUGHPUT_FLOOR = 0.80
LATENCY_BUDGET_MS = 15.0
MEMORY_BUDGET_MB = 128.0


def build_frames(layer):
    frames = []
    for i in range(BATCH):
        v = VERSIONS[i % len(VERSIONS)]
        frames.append((v, layer.compress(make_payload(v, PAYLOAD_SIZE), v)))
    return frames


def baseline_decode(dictionaries, version, frame):
    payload = frame[16:-4]
    d = zlib.decompressobj(zlib.MAX_WBITS, dictionaries[version])
    return d.decompress(payload) + d.flush()


def main():
    registry = DictionaryRegistry()
    dictionaries = {}
    for v in VERSIONS:
        dictionaries[v] = make_dictionary(v)
        registry.register(v, dictionaries[v])
    layer = CompatLayer(registry)
    frames = build_frames(layer)
    total_bytes = BATCH * PAYLOAD_SIZE

    start = time.perf_counter()
    for v, frame in frames:
        baseline_decode(dictionaries, v, frame)
    baseline_s = time.perf_counter() - start

    start = time.perf_counter()
    decoded = 0
    for _, frame in frames:
        layer.decompress(frame)
        decoded += 1
    routed_s = time.perf_counter() - start

    # Streaming pass: no frames retained, measures the decode path's
    # true high-water mark while churning a larger batch.
    for i in range(BATCH * 5):
        v = VERSIONS[i % len(VERSIONS)]
        layer.decompress(layer.compress(make_payload(v, PAYLOAD_SIZE), v))
    peak_rss_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0

    base_tput = total_bytes / baseline_s / 1e6
    routed_tput = total_bytes / routed_s / 1e6
    ratio = routed_tput / base_tput
    added_ms = (routed_s - baseline_s) / decoded * 1e3

    print(f"frames decoded        : {decoded}")
    print(f"baseline throughput   : {base_tput:8.1f} MB/s")
    print(f"routed throughput     : {routed_tput:8.1f} MB/s")
    print(f"throughput ratio      : {ratio:8.1%}  (floor {THROUGHPUT_FLOOR:.0%})")
    print(f"added latency / frame : {added_ms:8.4f} ms  (budget {LATENCY_BUDGET_MS} ms)")
    print(f"peak process RSS      : {peak_rss_mb:8.1f} MB  (budget {MEMORY_BUDGET_MB} MB)")

    ok = True
    if ratio < THROUGHPUT_FLOOR:
        print("FAIL: throughput below 80% of baseline")
        ok = False
    if added_ms > LATENCY_BUDGET_MS:
        print("FAIL: added latency exceeds 15 ms")
        ok = False
    if peak_rss_mb > MEMORY_BUDGET_MB:
        print("FAIL: memory exceeds 128 MB")
        ok = False
    print("RESULT:", "PASS" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
