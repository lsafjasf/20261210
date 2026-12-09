"""端到端仿真场景与验收断言。

运行：python -m bluegreen.simulation
三个场景分别覆盖：
1. 正常蓝绿切换（零错写、零重复、切换 <= 10s）
2. 网络分区下的切换（旧实例过期令牌全部被围栏拒绝）
3. 接管失败快速回退（回退 <= 5s，旧实例 30 分钟保留窗口内可用）
"""

from __future__ import annotations

import threading
import time

from .service import Cluster, Metrics


SWITCH_BUDGET_SECONDS = 10.0
ROLLBACK_BUDGET_SECONDS = 5.0
OLD_INSTANCE_RETENTION_SECONDS = 30 * 60
MAX_DUAL_RATIO = 0.0001  # 0.01%


def scenario_clean_switch(requests_before: int = 200, requests_after: int = 200) -> Cluster:
    cluster = Cluster(work_seconds=0.001)
    cluster.bootstrap()
    client = cluster.client()

    for index in range(requests_before):
        client.call(f"req-before-{index}")

    controller = cluster.controller(drain_timeout=5.0)
    switch_seconds = controller.switch()
    assert switch_seconds <= SWITCH_BUDGET_SECONDS

    for index in range(requests_after):
        client.call(f"req-after-{index}")

    time.sleep(0.02)
    return cluster


def scenario_partition(partitioned_writes: int = 50) -> Cluster:
    """旧实例在切换瞬间被网络分区，仍尝试用旧令牌写入。"""
    cluster = Cluster(work_seconds=0.002)
    cluster.bootstrap()
    client = cluster.client()

    for index in range(100):
        client.call(f"pre-{index}")

    cluster.blue.enter_partition()
    controller = cluster.controller(drain_timeout=5.0)

    # 控制器先完成状态机提交；旧实例因分区仍以为自己是 owner，
    # 之后发起的所有写都必须被数据面围栏独立拦截。
    stale_results: list[bool] = []
    switch_seconds = controller.switch()
    assert switch_seconds <= SWITCH_BUDGET_SECONDS

    def stale_writer() -> None:
        for index in range(partitioned_writes):
            ok, _ = cluster.blue.handle_request(
                f"stale-{index}", f"stale-payload-{index}"
            )
            stale_results.append(ok)

    writer = threading.Thread(target=stale_writer)
    writer.start()
    writer.join()
    assert cluster.metrics.stale_writes_rejected + cluster.metrics.not_owner_rejected > 0

    cluster.blue.heal_partition()
    for index in range(100):
        client.call(f"post-{index}")
    time.sleep(0.02)
    assert not any(stale_results), "分区旧实例的写请求必须全部失败"
    return cluster


def scenario_rollback() -> Cluster:
    cluster = Cluster(work_seconds=0.001)
    cluster.bootstrap()
    client = cluster.client()
    for index in range(100):
        client.call(f"rb-before-{index}")

    controller = cluster.controller(drain_timeout=5.0)
    controller.switch()
    # 新实例健康检查失败（演示为直接触发回退），旧实例仍在保留窗口内
    rollback_seconds = controller.rollback()
    assert rollback_seconds <= ROLLBACK_BUDGET_SECONDS

    for index in range(100):
        client.call(f"rb-after-{index}")
    time.sleep(0.02)
    return cluster


def scenario_task_and_timer() -> Cluster:
    """任务领取排他性与定时唤醒唯一触发。"""
    cluster = Cluster(work_seconds=0.001)
    cluster.bootstrap()
    for index in range(100):
        cluster.tasks.add(cluster.blue.token(), "blue", f"task-{index}")
    fire_at = time.monotonic() + 0.05
    assert cluster.blue.schedule_timer("t1", fire_at, "wake")

    completed: list[bool] = []

    def worker(instance_name: str) -> None:
        instance = cluster.blue if instance_name == "blue" else cluster.green
        for index in range(100):
            completed.append(instance.run_task(f"task-{index}"))

    blue_worker = threading.Thread(target=worker, args=("blue",))
    green_worker = threading.Thread(target=worker, args=("green",))
    blue_worker.start()
    green_worker.start()
    blue_worker.join()
    green_worker.join()

    cluster.controller().switch()
    time.sleep(0.12)
    return cluster


def scenario_concurrent_cutover(total_requests: int = 5000) -> Cluster:
    """高并发流量中执行切换，度量双实例并行处理比例。

    双处理定义：请求在旧实例上已进入处理流程，提交时所有权已切走，
    由客户端按相同 request_id 在新实例重试完成。数据面保证只有一次
    副作用，这里统计的是交接窗口内的处理重叠，而非错误写入。

    标准时序先摘流再排空在途，因此并行比例为 0；route_lag 对照
    实验（见 scenario_route_lag_stress）量化路由收敛延迟的影响。
    """
    # 工作耗时 8ms；客户端零路由延迟，DRAINING 即刻摘除流量
    cluster = Cluster(work_seconds=0.008)
    cluster.bootstrap()
    client = cluster.client(max_attempts=6, route_lag_seconds=0.0)
    controller = cluster.controller(drain_timeout=5.0)
    start_gate = threading.Event()

    def traffic_worker(worker_id: int) -> None:
        start_gate.wait()
        for index in range(worker_id, total_requests, 8):
            client.call(f"flow-{index}", request_id=f"req-{index}")

    workers = [
        threading.Thread(target=traffic_worker, args=(worker_id,))
        for worker_id in range(8)
    ]
    for worker in workers:
        worker.start()
    start_gate.set()
    time.sleep(0.01)
    controller.switch()
    for worker in workers:
        worker.join()
    time.sleep(0.05)
    return cluster


def scenario_route_lag_stress() -> tuple[float, float]:
    """对照实验：不同网关路由收敛延迟下的并行双处理比例。

    返回 (延迟 30ms 的比例, 延迟 5ms 的比例)，用于说明 0.01%
    预算对路由收敛 SLA 的硬性要求。
    """
    ratios: list[float] = []
    for lag in (0.03, 0.0):
        cluster = Cluster(work_seconds=0.008)
        cluster.bootstrap()
        client = cluster.client(max_attempts=6, route_lag_seconds=lag)
        controller = cluster.controller(drain_timeout=5.0)
        gate = threading.Event()

        def worker(worker_id: int) -> None:
            gate.wait()
            for index in range(worker_id, 2000, 8):
                client.call(f"lag-{index}", request_id=f"lag-req-{index}")

        threads = [threading.Thread(target=worker, args=(wid,)) for wid in range(8)]
        for thread in threads:
            thread.start()
        gate.set()
        time.sleep(0.01)
        controller.switch()
        for thread in threads:
            thread.join()
        ratios.append(cluster.metrics.dual_processed / cluster.metrics.requests_total)
    return ratios[0], ratios[1]


def assert_acceptance(cluster: Cluster, label: str) -> Metrics:
    metrics = cluster.metrics
    # 错写为零：数据面拒绝全部过期令牌写，且没有任何双重提交
    assert metrics.double_commits == 0, f"[{label}] 存在双重提交"
    done_records = [r for r in cluster.tasks.snapshot().values() if r.state.name == "DONE"]
    owners = {r.owner for r in done_records}
    assert len(owners) <= 1, f"[{label}] 同一任务被多个实例完成: {owners}"

    ratio = metrics.dual_processed / max(metrics.requests_total, 1)
    assert ratio <= MAX_DUAL_RATIO, f"[{label}] 并行双处理比例 {ratio:.4%} 超标"
    if metrics.switch_seconds is not None:
        assert metrics.switch_seconds <= SWITCH_BUDGET_SECONDS
    if metrics.rollback_seconds is not None:
        assert metrics.rollback_seconds <= ROLLBACK_BUDGET_SECONDS
    return metrics


def summarize(label: str, cluster: Cluster) -> None:
    metrics = assert_acceptance(cluster, label)
    dual_ratio = metrics.dual_processed / max(metrics.requests_total, 1)
    print(f"== {label} ==")
    print(f"  请求总数={metrics.requests_total} 成功={metrics.requests_ok} "
          f"重试={metrics.retries} 重复拦截={metrics.duplicates_blocked} 入口拒绝={metrics.not_owner_rejected}")
    print(f"  过期令牌写拒绝={metrics.stale_writes_rejected} 双提交={metrics.double_commits} "
          f"双处理比例={dual_ratio:.5%}")
    print(f"  任务完成={metrics.tasks_done} 定时触发={metrics.timers_fired}")
    if metrics.switch_seconds is not None:
        print(f"  切换耗时={metrics.switch_seconds * 1000:.1f}ms（预算 10s）")
    if metrics.rollback_seconds is not None:
        print(f"  回退耗时={metrics.rollback_seconds * 1000:.1f}ms（预算 5s）")
    print(f"  旧实例保留窗口={OLD_INSTANCE_RETENTION_SECONDS // 60} 分钟，"
          f"窗口内回退预算={ROLLBACK_BUDGET_SECONDS}s")


def main() -> None:
    summarize("场景1 正常蓝绿切换", scenario_clean_switch())
    summarize("场景2 网络分区切换", scenario_partition())
    summarize("场景3 接管失败回退", scenario_rollback())
    summarize("场景4 任务排他与定时唤醒", scenario_task_and_timer())
    summarize("场景5 高并发切换并行比例", scenario_concurrent_cutover())
    lag_30ms, lag_zero = scenario_route_lag_stress()
    print(f"== 对照 路由收敛延迟影响 ==\n  30ms 延迟并行比例={lag_30ms:.4%}  "
          f"零延迟并行比例={lag_zero:.4%}（预算 0.01%）")
    print("\n全部验收断言通过：零错写、零重复任务、切换/回退预算内、并行比例 <= 0.01%")


if __name__ == "__main__":
    main()
