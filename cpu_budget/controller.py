"""Feedback controller that re-prioritizes CPU budgets by foreground pressure.

Tier model (highest first):
  1. foreground (fg): latency/throughput SLOs are hard constraints
  2. background (bg): guaranteed a dynamic floor so hourly progress >= 60%
  3. low-priority (lp): admitted only from leftover budget, may queue

Every control tick the controller observes foreground pressure and
background progress debt, then emits a new Allocation whose total never
exceeds the configured CPU cap.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from .metrics import Ewma
from .slo import SloConfig


@dataclass
class Observation:
    """Signals sampled at one control tick.

    Attributes:
        fg_demand: CPU fraction the foreground would consume if unconstrained.
        fg_throughput_ratio: current foreground throughput / baseline.
        fg_p99_ms: current foreground p99 latency in milliseconds.
        bg_done_this_hour: background work completed in the current hour
            (same unit as bg_baseline_hourly).
        bg_baseline_hourly: background baseline progress per hour.
        hour_elapsed_s: seconds elapsed in the current hour window.
        bg_rate_per_share: measured background progress/sec per unit of
            CPU share (used to convert progress debt into a CPU floor).
        bg_backlogged: whether background has queued work beyond its floor
            that could absorb extra CPU right now.
    """

    fg_demand: float
    fg_throughput_ratio: float
    fg_p99_ms: float
    bg_done_this_hour: float
    bg_baseline_hourly: float
    hour_elapsed_s: float
    bg_rate_per_share: float
    bg_backlogged: bool = True


@dataclass
class Allocation:
    """Controller output: CPU shares per tier (fractions of the machine)."""

    fg_share: float
    bg_share: float
    lp_share: float

    @property
    def total(self) -> float:
        return self.fg_share + self.bg_share + self.lp_share


@dataclass
class BudgetController:
    """Closed-loop controller enforcing the mixed-load SLOs."""

    slo: SloConfig = field(default_factory=SloConfig)
    fg_gain: float = 0.5
    relax_gain: float = 0.2
    _fg_share: float = 0.0
    _fg_ratio_ewma: Ewma = field(default_factory=Ewma)

    def _bg_floor_share(self, obs: Observation) -> float:
        """CPU share background needs to still hit its hourly floor."""
        target = self.slo.bg_hourly_progress_floor * obs.bg_baseline_hourly
        debt = target - obs.bg_done_this_hour
        if debt <= 0.0 or obs.bg_rate_per_share <= 0.0:
            return 0.0
        remaining_s = max(3600.0 - obs.hour_elapsed_s, self.slo.control_interval_s)
        required_rate = debt / remaining_s
        return required_rate / obs.bg_rate_per_share

    def _fg_target_share(self, obs: Observation) -> float:
        """Adjust the foreground share toward what its SLOs require."""
        ratio = self._fg_ratio_ewma.update(obs.fg_throughput_ratio)
        throughput_breach = ratio < self.slo.fg_throughput_floor
        latency_breach = obs.fg_p99_ms > self.slo.fg_p99_limit_ms

        if throughput_breach or latency_breach:
            deficit = max(self.slo.fg_throughput_floor - ratio, 0.0)
            latency_deficit = max(
                obs.fg_p99_ms / self.slo.fg_p99_limit_ms - 1.0, 0.0
            )
            pressure = max(deficit, latency_deficit)
            self._fg_share += self.fg_gain * max(pressure, 0.05) * max(
                obs.fg_demand, 0.05
            )
        else:
            headroom = self._fg_share - obs.fg_demand
            if headroom > 0.0:
                self._fg_share -= self.relax_gain * headroom

        self._fg_share = max(self._fg_share, min(obs.fg_demand, self.slo.total_cpu_cap))
        return min(self._fg_share, self.slo.total_cpu_cap)

    def step(self, obs: Observation) -> Allocation:
        """Compute the next budget allocation from one observation."""
        cap = self.slo.total_cpu_cap

        fg_share = self._fg_target_share(obs)
        fg_share = min(fg_share, cap)

        bg_floor = min(self._bg_floor_share(obs), cap)
        leftover = max(cap - fg_share, 0.0)

        # Background receives at least its progress floor; when it is
        # backlogged it may also absorb leftover budget to work off debt.
        # Foreground SLOs always take precedence: if the cap cannot cover
        # both, background debt is deferred and recovered in later ticks.
        if obs.bg_backlogged:
            bg_share = max(bg_floor, leftover)
        else:
            bg_share = min(bg_floor, leftover)
        bg_share = min(bg_share, leftover)

        lp_share = max(cap - fg_share - bg_share, 0.0)

        return Allocation(fg_share=fg_share, bg_share=bg_share, lp_share=lp_share)
