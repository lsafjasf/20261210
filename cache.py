"""Generation-aware cache supporting dual-generation parallel reads.

Two cache generations can coexist in one instance. Reads always consult the
current generation first, then fall back to the previous generation (parallel
read). A cutover atomically promotes a new, empty generation; the old one is
kept for fallback until it is retired, so no in-flight request is dropped.
"""

import threading
from collections import OrderedDict


class Entry:
    __slots__ = ("value", "key_version", "size")

    def __init__(self, value, key_version, size):
        self.value = value
        self.key_version = key_version
        self.size = size


class LRUStore:
    """Byte-budgeted LRU store for one generation."""

    def __init__(self, max_bytes):
        self.max_bytes = max_bytes
        self._items = OrderedDict()
        self._bytes = 0
        self._lock = threading.Lock()

    def get(self, key):
        with self._lock:
            entry = self._items.get(key)
            if entry is not None:
                self._items.move_to_end(key)
            return entry

    def put(self, key, entry):
        with self._lock:
            old = self._items.pop(key, None)
            if old is not None:
                self._bytes -= old.size
            self._items[key] = entry
            self._bytes += entry.size
            while self._bytes > self.max_bytes and self._items:
                _, evicted = self._items.popitem(last=False)
                self._bytes -= evicted.size

    @property
    def used_bytes(self):
        with self._lock:
            return self._bytes

    def __len__(self):
        with self._lock:
            return len(self._items)


class Metrics:
    def __init__(self):
        self._lock = threading.Lock()
        self.counts = {
            "requests": 0,
            "current_hits": 0,
            "fallback_hits": 0,
            "source_fetches": 0,
            "failures": 0,
            "wrong_values": 0,
        }

    def incr(self, name, n=1):
        with self._lock:
            self.counts[name] += n

    def snapshot(self):
        with self._lock:
            return dict(self.counts)


class GenerationalCache:
    """Cache with at most two live generations and atomic cutover.

    Read path per key:
      1. current generation hit with fresh key_version -> return
      2. previous generation hit, revalidated cheaply against the source's
         per-key version map -> backfill into current generation, return
      3. fetch from source -> populate current generation, return

    Every returned value is validated against the source's current key
    version, so reads routed to the new generation are always correct.
    """

    def __init__(self, source, per_gen_bytes):
        self._source = source
        self._per_gen_bytes = per_gen_bytes
        self._lock = threading.Lock()
        self._current_gen = 0
        self._gens = {0: LRUStore(per_gen_bytes)}
        self.metrics = Metrics()

    def cutover(self):
        """Atomically promote a new empty generation.

        The previous generation stays readable for fallback; at most two
        generations are kept, so an older one (if any) is retired here.
        Returns the new generation id.
        """
        with self._lock:
            self._current_gen += 1
            new_gen = self._current_gen
            self._gens = {
                new_gen: LRUStore(self._per_gen_bytes),
                new_gen - 1: self._gens[new_gen - 1],
            }
            return new_gen

    def retire_previous(self):
        """Drop the fallback generation once convergence is done."""
        with self._lock:
            prev = self._current_gen - 1
            self._gens.pop(prev, None)

    def _snapshot_gens(self):
        with self._lock:
            current = self._current_gen
            return current, self._gens[current], self._gens.get(current - 1)

    def get(self, key):
        self.metrics.incr("requests")
        try:
            return self._get(key)
        except Exception:
            self.metrics.incr("failures")
            raise

    def _get(self, key):
        source = self._source
        current_version = source.key_version(key)

        _, current_store, prev_store = self._snapshot_gens()

        entry = current_store.get(key)
        if entry is not None and entry.key_version == current_version:
            self.metrics.incr("current_hits")
            return entry.value

        if prev_store is not None:
            entry = prev_store.get(key)
            if entry is not None and entry.key_version == current_version:
                current_store.put(key, entry)
                self.metrics.incr("fallback_hits")
                return entry.value

        value = source.fetch(key)
        current_store.put(key, Entry(value, current_version, source.entry_size(key)))
        self.metrics.incr("source_fetches")
        return value

    def generation_ids(self):
        with self._lock:
            return sorted(self._gens)

    def used_bytes(self):
        with self._lock:
            return sum(store.used_bytes for store in self._gens.values())
