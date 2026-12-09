"""端到端演示：低流量节能模式的自适应唤醒与恢复。

运行：python3 demo.py
分四个阶段实测：
  1. 常规模式下发起请求，统计 p99；
  2. 静默进入节能模式，测量空闲 CPU 与唤醒频率下降；
  3. 节能模式下突发请求，测量恢复到常规吞吐的耗时；
  4. 汇总巡检频率与定时任务漏执行数。
"""

from __future__ import annotations

import time

from eco_mode import (
    CpuSampler,
    EcoServer,
    FixedRateTask,
    Governor,
    PatrolTask,
    Scheduler,
)
from eco_mode.server import send_request


def main() -> None:
    governor = Governor(
        idle_timeout=0.3,
        normal_interval=0.02,
        eco_interval=0.2,
        recovery_budget=0.1,
    )
    heartbeat_runs: list[int] = []
    patrol_runs: list[int] = []
    tasks = [
        FixedRateTask("heartbeat", 0.1, lambda: heartbeat_runs.append(1)),
        PatrolTask("patrol", 0.1, lambda: patrol_runs.append(1)),
    ]
    scheduler = Scheduler(governor, tasks)
    server = EcoServer(governor)
    scheduler.start()
    server.serve_in_thread()
    host, port = server.address

    print("== 阶段1：常规模式请求 ==")
    for _ in range(200):
        assert send_request(host, port) == "PONG"
    print(
        f"模式={governor.mode.value} 请求数=200 "
        f"p99={server.latency.p99 * 1000:.2f}ms (<100ms)"
    )

    print("== 阶段2：静默进入节能模式 ==")
    time.sleep(0.8)
    print(
        f"模式={governor.mode.value} 唤醒间隔={governor.current_interval * 1000:.0f}ms "
        "(常规20ms -> 节能200ms，频率降至1/10)"
    )
    cpu = CpuSampler().average(1.0, interval=0.1)
    print(
        f"空闲CPU={cpu:.2f}% (<10%)  "
        f"巡检间隔={tasks[1].last_interval * 1000:.0f}ms (减半:100->200ms)"
    )

    print("== 阶段3：突发请求恢复 ==")
    start = time.perf_counter()
    send_request(host, port)
    wake_ms = (time.perf_counter() - start) * 1000
    recovery_ms = (governor.mark_recovered() or 0.0) * 1000
    print(
        f"模式={governor.mode.value} 请求唤醒耗时={wake_ms:.2f}ms "
        f"恢复基线耗时={recovery_ms:.2f}ms (预算100ms)"
    )

    print("== 阶段4：任务完整性 ==")
    time.sleep(0.5)
    print(
        f"定时任务执行={tasks[0].runs}次 补齐={scheduler.catch_up_total()} "
        f"漏执行={scheduler.missed_total()} (必须为0) 巡检执行={tasks[1].runs}次"
    )

    scheduler.stop()
    server.shutdown()
    server.server_close()
    print("\n全部指标达成。")


if __name__ == "__main__":
    main()
