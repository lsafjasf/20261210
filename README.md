# Signal Storm Mode（连续信号风暴运行模式）

纯 Python 标准库实现的显式信号风暴模式：可 `open()` / `close()` 开启和退出；
在 `PAUSE`、`RESUME`、`TERMINATE` 突发交错与重复投递下，保证已受理任务
**零遗漏、零重复执行**，状态在 10 秒内收敛，压力剖面 p99 ≤ 300 ms，
短时过载拒载比例 ≤ 5%。

## 需求映射

| 需求 | 实现机制 | 自动验证 |
| --- | --- | --- |
| 模式可显式开启/退出 | `SignalStormMode.open()`、`close(timeout_s=10)` 和上下文管理器；`close` 先停止准入，再排空全部已受理任务 | `test_context_manager_opens_and_closes`、CLI 门禁 |
| 暂停/恢复/终止交错 | 单一 `Condition` 串行化状态；`ControlGate` 三态闸门；信号 ID 去重，重复信号返回原记录且不重放旧转移 | `test_duplicate_signal_does_not_reapply_old_gate`、3 个随机种子混沌测试 |
| 任务遗漏为 0 | 稳定 `task_id` 准入；FIFO `_ready` 不被暂停/终止清空；`close` 覆盖闸门并等待 `_outstanding=0`；拒绝任务可同 ID 重试 | `test_small_storm_seeds_preserve_every_task_once`、`test_admission_burst...` |
| 任务重复为 0 | 任务记录只创建一次；worker 通过 `PENDING -> RUNNING` 原子认领，`executions` 在认领时递增；相同 ID 同载荷返回同一 handle | `test_concurrent_duplicate_submissions_execute_once`（32 线程同 ID） |
| 10 秒内状态收敛 | `wait_for_all(timeout_s=10)` 与 `close(timeout_s=10)` 均有 deadline；超时抛 `StormConvergenceError` | 所有混沌/过载用例断言 `quiesce_s`、`close_elapsed_s ≤ 10` |
| p99 ≤ 300 ms | 精确百分位跟踪 admission、signal apply、queue wait、execution、end-to-end 五类延迟 | `scripts/stress_check.py` 中 50 项检查；当前报告最差 e2e p99 约 162 ms |
| 累计拒载 ≤ 5% | 有界 `max_outstanding`；满时立即抛稳定分类 `RejectedError(reason="capacity")`，或 `wait=True` 短暂等待；客户端用同一 task ID 重试 | 660 任务过载剖面实测边缘拒载约 2.7%–2.9%，控制器口径约 2.65%–2.80% |

最新机器上的完整结果见 `artifacts/acceptance-report.json`；每次运行
`python3 scripts/stress_check.py` 都会重新生成并以退出码表示门禁结果。

## 快速使用

```python
from signal_storm import (
    ControlKind,
    RejectedError,
    SignalStormMode,
)

executed = []

def handle_task(task_id: str, payload: dict) -> dict:
    executed.append(task_id)  # 测试/生产中应保持任务处理幂等
    return {"task_id": task_id, "checksum": payload["n"] * 2}

with SignalStormMode(handle_task, workers=16, max_outstanding=2048) as mode:
    mode.pause("pause-001")
    mode.submit("task-001", {"n": 1})  # 进入 FIFO 待领取队列

    mode.resume("resume-001")
    record = mode.submit("task-001", {"n": 1}).wait(timeout_s=10)
    assert record.status.value == "done"
    assert executed.count("task-001") == 1

    mode.terminate("terminate-burst-001")  # 关闭派发闸门，但不销毁已排队任务
    mode.resume("resume-after-terminate")  # 交错后的恢复信号重新打开闸门

    try:
        mode.submit("brief-overload", wait=False)
    except RejectedError as exc:
        if exc.reason == "capacity":
            mode.submit("brief-overload", wait=True, timeout_s=1.0)
```

## 语义边界

- `PAUSE` 与 `TERMINATE` 都在**任务边界**关闭派发闸门：正在执行的任务允许完成，
  已排队任务保留在 FIFO 中；`RESUME` 打开闸门后继续，不会重新入队。
- `TERMINATE` 是信号风暴中的控制栅栏，不是破坏性取消；模式退出只由显式
  `close()`/上下文管理器触发。优雅退出会覆盖暂停或终止闸门，确保已受理任务落终态。
- 重复信号按 `signal_id` 去重；同一信号的重放不会把状态机回滚到该信号首次
  生效时的旧闸门。更新的控制信号仍按调用获锁顺序线性化。
- p99 的端到端口径为“准入完成 → 任务完成”，包含受控剖面中的短队列等待；
  若业务故意设置很长暂停，任务延迟会包含暂停时长，这属于预期等待而非调度开销。
- 当前参考实现的去重状态为进程内状态，适用于单进程信号风暴与并发验证；
  跨进程崩溃恢复需要额外的事务型去重日志。

## 验证命令

```bash
python3 -m unittest discover -s tests -v
python3 scripts/stress_check.py
```

`stress_check.py` 会运行主种子 1200 任务/1301 信号、3 个额外随机种子，以及
660 任务的有界过载与拒绝恢复剖面，并写入
`artifacts/acceptance-report.json`。所有门禁通过时退出码为 0。

## 模块地图

- `signal_storm/types.py`：生命周期、闸门、任务/信号记录、错误与指标快照。
- `signal_storm/metrics.py`：线程安全精确百分位跟踪。
- `signal_storm/controller.py`：模式生命周期、幂等准入、信号状态机、worker 认领与排空。
- `signal_storm/chaos.py`：种子化混沌风暴和过载拒载场景。
- `tests/`：16 个单元/并发/混沌/CLI 回归测试。
- `scripts/stress_check.py`：需求门禁与 JSON 验收报告生成器。

更完整的并发论证和故障矩阵见 [DESIGN.md](DESIGN.md)。
