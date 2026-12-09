"""Benchmark harness validating the dual-generation cutover requirements.

Verified targets:
  - new-generation read correctness: 100%
  - failed requests: 0
  - cutover convergence: < 5 s
  - throughput during cutover: >= 85% of baseline
  - hit-rate drop: <= 10 percentage points
  - memory peak: <= 384 MB
"""

import random
import resource
import threading
import time

from cache import GenerationalCache

NUM_KEYS = 50_000
HOT_KEYS = 5_000
VALUE_SIZE = 512
PER_GEN_BYTES = 128 * 1024 * 1024
MEMORY_LIMIT_BYTES = 384 * 1024 * 1024
BASELINE_SECONDS = 3.0
CUTOVER_WINDOW_SECONDS = 5.0
READER_THREADS = 8
FETCH_LATENCY_SECONDS = 0.0002
CHANGED_FRACTION = 0.05


def make_value(key, version):
    body = f"{key}:v{version}:"
    return (body + "x" * VALUE_SIZE)[:VALUE_SIZE]


class VersionedSource:
    """Backing store with per-key versions and simulated fetch latency."""

    def __init__(self, num_keys, fetch_latency):
        self._latency = fetch_latency
        self._data = {}
        for i in range(num_keys):
            key = f"key-{i}"
            self._data[key] = (make_value(key, 1), 1)

    def key_version(self, key):
        return self._data[key][1]

    def peek(self, key):
        return self._data[key][0]

    def fetch(self, key):
        time.sleep(self._latency)
        return self._data[key][0]

    def entry_size(self, key):
        return VALUE_SIZE

    def bump(self, keys):
        """Publish a new data generation for the given keys."""
        for key in keys:
            _, version = self._data[key]
            self._data[key] = (make_value(key, version + 1), version + 1)


class Reader(threading.Thread):
    def __init__(self, cache, source, picker, stop_event):
        super().__init__(daemon=True)
        self.cache = cache
        self.source = source
        self.picker = picker
        self.stop_event = stop_event
        self.ops = 0
        self.wrong = 0

    def run(self):
        cache, source, picker, stop = self.cache, self.source, self.picker, self.stop_event
        while not stop.is_set():
            key = picker()
            expected_before = source.peek(key)
            value = cache.get(key)
            if value != expected_before and value != source.peek(key):
                self.wrong += 1
            self.ops += 1


def make_picker(rng):
    hot = [f"key-{i}" for i in range(HOT_KEYS)]
    cold = [f"key-{i}" for i in range(HOT_KEYS, NUM_KEYS)]

    def pick():
        if rng.random() < 0.9:
            return hot[rng.randrange(HOT_KEYS)]
        return cold[rng.randrange(len(cold))]

    return pick


def run_readers(cache, source, seconds):
    stop = threading.Event()
    readers = [
        Reader(cache, source, make_picker(random.Random(i)), stop)
        for i in range(READER_THREADS)
    ]
    for reader in readers:
        reader.start()
    return readers, stop


def stop_readers(readers, stop):
    stop.set()
    for reader in readers:
        reader.join()
    return sum(r.ops for r in readers), sum(r.wrong for r in readers)


def measure_convergence(cache, cutover_at, deadline):
    """Return seconds until fallback/fetch traffic drops below 1% of reads."""
    last = cache.metrics.snapshot()
    last_t = cutover_at
    while time.monotonic() < deadline:
        time.sleep(0.05)
        now = time.monotonic()
        snap = cache.metrics.snapshot()
        reqs = snap["requests"] - last["requests"]
        misses = (snap["fallback_hits"] - last["fallback_hits"]) + (
            snap["source_fetches"] - last["source_fetches"]
        )
        if reqs > 0 and misses / reqs < 0.01:
            return now - cutover_at
        last, last_t = snap, now
    return None


def hit_rate(snapshot):
    hits = snapshot["current_hits"] + snapshot["fallback_hits"]
    return hits / snapshot["requests"] if snapshot["requests"] else 0.0


def main():
    source = VersionedSource(NUM_KEYS, FETCH_LATENCY_SECONDS)
    cache = GenerationalCache(source, PER_GEN_BYTES)
    for i in range(NUM_KEYS):
        cache.get(f"key-{i}")

    readers, stop = run_readers(cache, source, CUTOVER_WINDOW_SECONDS)

    # --- Baseline: steady-state window on the warm single-generation cache ---
    base_ops0 = sum(r.ops for r in readers)
    base_snap0 = cache.metrics.snapshot()
    base_t0 = time.monotonic()
    time.sleep(BASELINE_SECONDS)
    baseline_qps = (sum(r.ops for r in readers) - base_ops0) / (
        time.monotonic() - base_t0
    )
    base_snap1 = cache.metrics.snapshot()
    baseline_hit = hit_rate(
        {k: base_snap1[k] - base_snap0[k] for k in base_snap1}
    )

    # --- Cutover: bump 5% of keys, promote a new generation mid-flight ---
    changed = random.Random(42).sample(
        [f"key-{i}" for i in range(NUM_KEYS)], int(NUM_KEYS * CHANGED_FRACTION)
    )
    source.bump(changed)
    cutover_at = time.monotonic()
    cut_ops0 = sum(r.ops for r in readers)
    cut_snap0 = cache.metrics.snapshot()
    new_gen = cache.cutover()
    convergence = measure_convergence(
        cache, cutover_at, cutover_at + CUTOVER_WINDOW_SECONDS
    )

    elapsed = time.monotonic() - cutover_at
    remaining = CUTOVER_WINDOW_SECONDS - elapsed
    if remaining > 0:
        time.sleep(remaining)
    cut_qps = (sum(r.ops for r in readers) - cut_ops0) / (
        time.monotonic() - cutover_at
    )
    total_ops, cut_wrong = stop_readers(readers, stop)
    snap1 = cache.metrics.snapshot()
    cache.retire_previous()
    cut_window = {k: snap1[k] - cut_snap0[k] for k in snap1}
    cut_hit = hit_rate(cut_window)
    peak_rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024

    checks = [
        ("new-gen read correctness = 100%", cut_wrong == 0,
         f"{cut_wrong} wrong values"),
        ("failed requests = 0", snap1["failures"] == 0,
         f"{snap1['failures']} failures"),
        ("convergence < 5 s",
         convergence is not None and convergence < 5.0,
         f"{convergence:.2f}s" if convergence is not None else "not converged"),
        ("throughput >= 85% of baseline", cut_qps >= 0.85 * baseline_qps,
         f"{cut_qps:.0f} vs {baseline_qps:.0f} ops/s "
         f"({cut_qps / baseline_qps:.1%})"),
        ("hit-rate drop <= 10pp", cut_hit >= baseline_hit - 0.10,
         f"{baseline_hit:.2%} -> {cut_hit:.2%}"),
        ("memory peak <= 384 MB", peak_rss <= MEMORY_LIMIT_BYTES,
         f"peak RSS {peak_rss / 1024 / 1024:.0f} MB, "
         f"cache budget {cache.used_bytes() / 1024 / 1024:.0f} MB"),
    ]

    print(f"baseline: {baseline_qps:.0f} ops/s, hit {baseline_hit:.2%}, "
          f"total ops {total_ops}")
    print(f"cutover : gen {new_gen}, {cut_qps:.0f} ops/s, hit {cut_hit:.2%}, "
          f"convergence {convergence and round(convergence, 2)}s")
    print(f"windows : gens live during switch = {cache.generation_ids()}")
    ok = True
    for name, passed, detail in checks:
        ok &= passed
        print(f"[{'PASS' if passed else 'FAIL'}] {name} ({detail})")
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    main()
