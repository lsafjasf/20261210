"""端到端演示：代际预演 → 渐进放量 → 原子切流 → SLA 核验。"""

import time

from router_migration import (
    DualGenerationRouter,
    Instance,
    MigrationConfig,
    RolloutDecision,
    RolloutPolicy,
    RouteRequest,
)


def main() -> None:
    policy = RolloutPolicy()
    router = DualGenerationRouter(
        old=Instance("old-v1", generation=1, handler=lambda payload: ("v1", payload)),
        new=Instance("new-v2", generation=2, handler=lambda payload: ("v2", payload)),
        config=MigrationConfig(),
    )

    print("== 1. 代际预演 ==")
    router.begin_shadow()
    for index in range(50):
        router.dispatch(RouteRequest(f"shadow-{index}", payload=index))
    print(f"状态={router.table.state.value}，影子流量不改变主响应")

    print("== 2. 渐进放量（自动推进，异常即回退）==")
    router.begin_ramp(policy.plan[0].percent)
    stage = policy.stage_at(router.table.ramp_percent)
    request_index = 0
    while True:
        stage_start = time.monotonic()
        for _ in range(stage.min_samples):
            router.dispatch(
                RouteRequest(f"req-{request_index}", payload=request_index)
            )
            request_index += 1
        decision = policy.evaluate(
            stage, router.metrics.snapshot(), time.monotonic() - stage_start
        )
        if decision == RolloutDecision.ROLLBACK:
            router.rollback()
            print("触发自动回退，流量全部回到旧代际")
            return
        if decision == RolloutDecision.HOLD:
            continue
        if decision == RolloutDecision.COMPLETE:
            break
        stage = policy.next_stage(stage)
        assert stage is not None
        router.set_ramp(stage.percent)
        print(f"放量推进到 {stage.percent}%")

    print("== 3. 原子切流并等待收敛 ==")
    table, converged = router.promote_and_drain()
    print(f"状态={table.state.value}，5s 预算内收敛={converged}")

    report = router.metrics.snapshot()
    print("== 4. SLA 报告 ==")
    print(f"总请求={report.total} 错误路由={report.misroutes} 重复任务={report.duplicates}")
    print(f"正常 p99={report.normal_p99_ms:.3f}ms（上限 {report.p99_limit_ms}ms）")
    print(f"收敛耗时={report.convergence_ms:.3f}ms（上限 {report.convergence_limit_s * 1000:.0f}ms）")
    print(f"整体健康={report.healthy}")


if __name__ == "__main__":
    main()
