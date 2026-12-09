"""Dynamic CPU budget reallocation controller.

Implements the business SLOs:
  - foreground throughput >= 90% of baseline under mixed load
  - foreground p99 latency <= 200 ms
  - background completes >= 60% of baseline progress per hour
  - total CPU usage <= 85%
  - low-priority tasks may be queued
"""

from .slo import SloConfig
from .controller import BudgetController, Allocation
from .scheduler import LowPriorityQueue

__all__ = ["SloConfig", "BudgetController", "Allocation", "LowPriorityQueue"]
