"""端到端演示：双集群预热与渐进交接。

运行：python3 run_demo.py
"""

from __future__ import annotations

from cache_migration import MigrationConfig, Simulation, SimulationConfig


def main() -> None:
    config = SimulationConfig()
    config.migration = MigrationConfig(
        warmup_ticks=60,
        extension_ticks=10,
        gate_window_ticks=10,
        ramp_step=0.1,
    )
    simulation = Simulation(config)
    simulation.run_baseline()

    print("== 基线（老集群稳态） ==")
    print(f"命中率        : {simulation.baseline_hit_rate:.1%}")
    print(f"回源/tick     : {simulation.baseline_origin_per_tick:.1f}")
    print(f"预算上限(2x)  : {simulation.budget.limit_per_window:.0f}/窗口")

    simulation.run_migration()
    gate = simulation.controller.last_gate
    print("\n== 交接门禁 ==")
    print(f"阶段          : {simulation.controller.phase.value}")
    print(f"错误命中      : {gate.error_rate:.2%}（要求 0）")
    print(f"整体命中率    : {gate.hit_rate:.1%}（要求 >= 70%）")
    print(f"新集群直命中  : {gate.new_direct_hit_rate:.1%}（要求 >= 70%）")
    print(f"p99 延迟      : {gate.p99_ms:.1f} ms（要求 <= 150 ms）")
    print(f"回源倍数      : {gate.origin_multiple:.2f}x（要求 <= 2x）")
    if not gate.passed:
        for reason in gate.reasons:
            print(f"  未通过: {reason}")
        return

    reports = simulation.post_cutover_ticks(ticks=5)
    print("\n== 交接后新集群独立稳态（5 个 tick） ==")
    for report in reports:
        print(
            f"tick {report.tick:>2} | 命中率 {report.hit_rate:.1%} | "
            f"错误 {report.error_rate:.2%} | p99 {report.p99_ms:6.1f} ms | "
            f"回源 {report.origin_calls}"
        )
    print(
        "\n额外空间已回收，新集群容量 = "
        f"{simulation.new_cluster.capacity}（基线容量 "
        f"{config.baseline_capacity}）"
    )


if __name__ == "__main__":
    main()
