import os
import time
import unittest

from eco_mode.governor import Governor, Mode
from eco_mode.metrics import CpuSampler
from eco_mode.scheduler import FixedRateTask, Scheduler


@unittest.skipUnless(os.path.exists("/proc/stat"), "Linux /proc/stat required")
class CpuIdleTest(unittest.TestCase):
    def test_idle_cpu_below_10_percent(self) -> None:
        governor = Governor(
            idle_timeout=0.2,
            normal_interval=0.05,
            eco_interval=0.5,
        )
        runs = []
        task = FixedRateTask("heartbeat", 1.0, lambda: runs.append(1))
        scheduler = Scheduler(governor, [task])
        sampler = CpuSampler()

        scheduler.start()
        time.sleep(0.5)
        self.assertIs(governor.mode, Mode.ECO)
        usage = sampler.average(1.0, interval=0.1)
        scheduler.stop()

        self.assertLess(usage, 10.0, f"idle CPU {usage:.2f}% exceeds 10% budget")


if __name__ == "__main__":
    unittest.main()
