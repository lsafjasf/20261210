"""Runtime resource accounting and enforcement."""

import os
import threading
import time

from .errors import MemoryLimitError, QuotaExceededError


def read_rss_bytes(pid=None):
    """Return resident set size in bytes via /proc (Linux)."""
    pid = pid or os.getpid()
    status_path = f"/proc/{pid}/status"
    try:
        with open(status_path, "r", encoding="ascii") as stream:
            for line in stream:
                if line.startswith("VmRSS:"):
                    parts = line.split()
                    return int(parts[1]) * 1024
    except (FileNotFoundError, ProcessLookupError, ValueError):
        pass
    return 0


def directory_bytes(path):
    """Sum the apparent size of every regular file below ``path``."""
    total = 0
    if not path or not os.path.isdir(path):
        return 0
    for root, _dirs, files in os.walk(path):
        for name in files:
            full = os.path.join(root, name)
            try:
                total += os.path.getsize(full)
            except OSError:
                continue
    return total


class ResourceMonitor:
    """Tracks output, temporary space and memory against a quota policy."""

    def __init__(self, config, source_bytes, temp_root=None, pid=None):
        self.config = config
        self.source_bytes = source_bytes
        self.temp_root = temp_root
        self.pid = pid
        self.output_bytes = 0
        self.temp_limit = config.temp_limit_for_source(source_bytes)
        self.memory_peak_bytes = 0
        self._stop = threading.Event()
        self._thread = None
        self._failure = None
        self.background_polling = False
        self._bytes_since_sample = 0
        self._sample_stride = 4 * 1024 * 1024

    def start(self):
        interval = self.config.poll_interval_seconds
        # A background thread adds GCP/scheduling noise to the hot path. When
        # the poll interval is zero the caller drives sampling synchronously.
        if interval <= 0:
            self._thread = None
            return self
        self._thread = threading.Thread(
            target=self._poll_loop, args=(interval,),
            name="mla-resource-monitor", daemon=True,
        )
        self._thread.start()
        self.background_polling = True
        return self

    def _poll_loop(self, interval):
        while not self._stop.wait(interval):
            try:
                self.sample()
            except (MemoryLimitError, QuotaExceededError) as error:
                self._failure = error
                return

    def sample(self):
        self._bytes_since_sample = 0
        rss = read_rss_bytes(self.pid)
        if rss > self.memory_peak_bytes:
            self.memory_peak_bytes = rss
        limit = self.config.memory_limit_bytes
        if rss > limit:
            raise MemoryLimitError(limit, rss)
        if self.temp_root:
            usage = directory_bytes(self.temp_root)
            if usage > self.temp_limit:
                raise QuotaExceededError(
                    "temp_bytes",
                    self.temp_limit,
                    usage,
                    f"temporary usage {usage} bytes exceeds 20% source limit "
                    f"{self.temp_limit} bytes",
                )
        return rss

    def note_bytes(self, count):
        """Drive synchronous sampling on a byte cadence (no background thread)."""
        self._bytes_since_sample += count
        if self._bytes_since_sample >= self._sample_stride:
            self.sample()

    def account_output(self, additional_bytes):
        self.output_bytes += additional_bytes
        self.config.check_output(self.output_bytes)

    def check_temp_now(self):
        if not self.temp_root:
            return 0
        usage = directory_bytes(self.temp_root)
        if usage > self.temp_limit:
            raise QuotaExceededError(
                "temp_bytes",
                self.temp_limit,
                usage,
                f"temporary usage {usage} bytes exceeds 20% source limit "
                f"{self.temp_limit} bytes",
            )
        return usage

    def stop(self):
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=1.0)
        if self._thread is not None:
            try:
                self.sample()
            except (MemoryLimitError, QuotaExceededError) as error:
                if self._failure is None:
                    self._failure = error
        return self._failure

    def raise_if_failed(self):
        if self._failure is not None:
            raise self._failure
