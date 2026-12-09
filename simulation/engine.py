"""Discrete-time simulation of mixed fg/bg/lp load.

The machine has 1.0 CPU. Each tick the controller reallocates shares and
the workloads consume whatever their tier was granted. When a tier gets
less CPU than its demand, its queue grows and latency rises.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Callable, List

from cpu_budget.controller import Allocation, BudgetController, Observation
from cpu_budget.metrics import LatencyWindow
from cpu_budget.scheduler import LowPriorityQueue, LowPriorityTask
from cpu_budget.slo import SloConfig


@dataclass
class ForegroundModel:
    """Request-driven foreground workload with queueing latency."""

    cpu_per_req: float = 0.002
    base_latency_ms: float = 40.0
    backlog: float = 0.0

    def demand(self, arrival_rate: float) -> float:
        return arrival_rate * self.cpu_per_req + self.backlog

    def run_tick(self, share, arrival_rate, interval_s, rng):
        """Return (served_requests, latency_samples_ms) for one tick."""
        offered = arrival_rate * interval_s
        capacity = share / self.cpu_per_req * interval_s
        backlog_in = self.backlog * interval_s
        served = min(offered + backlog_in, capacity)
        self.backlog = max(offered + backlog_in - served, 0.0) / interval_s

        utilization = min((offered + backlog_in) / capacity, 4.0) if capacity > 0 else 4.0
        samples = []
        for _ in range(min(int(served), 200)):
            queue_ms = self.base_latency_ms * utilization ** 2
            samples.append(self.base_latency_ms + queue_ms + rng.uniform(0.0, 5.0))
        return served, samples


@dataclass
class BackgroundModel:
    """Linear-progress background workload (progress/sec per CPU share)."""

    rate_per_share: float = 0.02
    backlogged: bool = True

    def run_tick(self, share: float, interval_s: float) -> float:
        return self.rate_per_share * share * interval_s


@dataclass
class TickRecord:
    t_s: float
    fg_share: float
    bg_share: float
    lp_share: float
    fg_offered: float
    fg_served: float
    fg_p99_ms: float
    bg_progress: float
    lp_queue_depth: int


@dataclass
class Simulation:
    """Runs the controller against synthetic workloads and records SLOs."""

    slo: SloConfig = field(default_factory=SloConfig)
    fg: ForegroundModel = field(default_factory=ForegroundModel)
    bg: BackgroundModel = field(default_factory=BackgroundModel)
    seed: int = 7

    def run(self, duration_s, arrival_profile, lp_submit_every_s=5.0):
        rng = random.Random(self.seed)
        controller = BudgetController(slo=self.slo)
        lp_queue = LowPriorityQueue()
        latency = LatencyWindow()
        interval = self.slo.control_interval_s
        bg_baseline_hourly = self.bg.rate_per_share * 0.5 * 3600.0

        records: List[TickRecord] = []
        bg_done_hour = 0.0
        hour_start = 0.0
        task_seq = 0
        t = 0.0
        while t < duration_s:
            if t - hour_start >= 3600.0:
                hour_start = t
                bg_done_hour = 0.0

            arrival_rate = arrival_profile(t)
            obs = Observation(
                fg_demand=self.fg.demand(arrival_rate),
                fg_throughput_ratio=self._fg_ratio(records),
                fg_p99_ms=latency.p99 if len(latency) else 0.0,
                bg_done_this_hour=bg_done_hour,
                bg_baseline_hourly=bg_baseline_hourly,
                hour_elapsed_s=t - hour_start,
                bg_rate_per_share=self.bg.rate_per_share,
                bg_backlogged=self.bg.backlogged,
            )
            alloc: Allocation = controller.step(obs)

            served, samples = self.fg.run_tick(
                alloc.fg_share, arrival_rate, interval, rng
            )
            for sample in samples:
                latency.add(sample)
            bg_done_hour += self.bg.run_tick(alloc.bg_share, interval)

            if lp_submit_every_s > 0 and int(t) % int(lp_submit_every_s) == 0:
                task_seq += 1
                lp_queue.submit(
                    LowPriorityTask(f"lp-{task_seq}", cpu_cost=0.05, enqueued_at=t)
                )
            lp_queue.admit(alloc.lp_share, interval)

            records.append(
                TickRecord(
                    t_s=t,
                    fg_share=alloc.fg_share,
                    bg_share=alloc.bg_share,
                    lp_share=alloc.lp_share,
                    fg_offered=arrival_rate * interval,
                    fg_served=served,
                    fg_p99_ms=latency.p99,
                    bg_progress=self.bg.rate_per_share * alloc.bg_share * interval,
                    lp_queue_depth=lp_queue.depth,
                )
            )
            t += interval
        return records

    @staticmethod
    def _fg_ratio(records: List[TickRecord]) -> float:
        if not records:
            return 1.0
        recent = records[-30:]
        offered = sum(r.fg_offered for r in recent)
        served = sum(r.fg_served for r in recent)
        return served / offered if offered > 0 else 1.0
