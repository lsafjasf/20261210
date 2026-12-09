"""Small standard-library performance measurement helpers."""

from __future__ import annotations

import os
import resource
import threading
import time
from dataclasses import dataclass


def percentile(values: list[float], quantile: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, int(round(quantile * (len(ordered) - 1))))
    return ordered[index]


@dataclass
class CpuSample:
    elapsed_seconds: float
    cpu_cores: float


class CpuPeakSampler:
    """Sample aggregate process CPU consumption in cores.

    The sample includes every thread in the process. A value of 2.0 means the
    process used one full CPU for the sample interval; 2.0 cores is the gate.
    """

    def __init__(self, interval_seconds: float = 0.02) -> None:
        self.interval_seconds = interval_seconds
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="cpu-sampler", daemon=True)
        self._ticks_per_second = os.sysconf("SC_CLK_TCK")
        self.samples: list[float] = []
        self.peak_cores = 0.0
        self.average_cores = 0.0
        self._cpu_ticks_start = 0
        self._wall_start = 0.0
        self._cpu_ticks_end = 0
        self._wall_end = 0.0

    def start(self) -> "CpuPeakSampler":
        cpu_ticks, wall = self._read_cpu()
        self._cpu_ticks_start = cpu_ticks
        self._wall_start = wall
        self._thread.start()
        return self

    def stop(self) -> dict:
        self._stop.set()
        self._thread.join(timeout=2.0)
        cpu_ticks, wall = self._read_cpu()
        self._cpu_ticks_end = cpu_ticks
        self._wall_end = wall
        wall_seconds = max(1e-9, self._wall_end - self._wall_start)
        self.average_cores = (
            max(0, self._cpu_ticks_end - self._cpu_ticks_start)
            / self._ticks_per_second
            / wall_seconds
        )
        peak_rss_kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return {
            "peak_cpu_cores": round(self.peak_cores, 4),
            "average_cpu_cores": round(self.average_cores, 4),
            "sample_count": len(self.samples),
            "sample_interval_seconds": self.interval_seconds,
            "peak_rss_kib": int(peak_rss_kb),
        }

    def _run(self) -> None:
        last_cpu, last_wall = self._read_cpu()
        while not self._stop.wait(self.interval_seconds):
            current_cpu, current_wall = self._read_cpu()
            cpu_seconds = max(0, current_cpu - last_cpu) / self._ticks_per_second
            wall_seconds = max(1e-9, current_wall - last_wall)
            cores = cpu_seconds / wall_seconds
            self.samples.append(cores)
            if cores > self.peak_cores:
                self.peak_cores = cores
            last_cpu, last_wall = current_cpu, current_wall

    def _read_cpu(self) -> tuple[int, float]:
        with open(f"/proc/{os.getpid()}/stat", "r", encoding="ascii") as fp:
            stat = fp.read()
        after_comm = stat[stat.rfind(")") + 2 :]
        fields = after_comm.split()
        utime = int(fields[11])
        stime = int(fields[12])
        return utime + stime, time.monotonic()
