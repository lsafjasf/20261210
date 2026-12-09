# Signal Storm Mode 设计说明

## 1. 目标与验收口径

需求不是单纯提高信号处理速度，而是在控制信号与任务提交高度交错时维持正确性：

- 模式必须由调用方显式开启和退出，不能默认拦截或吞掉信号。
- `PAUSE`、`RESUME`、`TERMINATE` 可突发、重复、乱序到达。
- 每个被受理的任务最终恰好执行一次：遗漏数和重复副作用数均为 0。
- 风暴停止或模式退出后，调度状态与任务集合在 10 秒内收敛。
- 关键延迟 p99 ≤ 300 ms；允许有界拒载，但累计拒载率 ≤ 5%。

本实现使用 Python 标准库线程与条件变量，避免第三方依赖和事件循环对同步调用方的限制。

## 2. 并发结构

```
Producer threads ── submit(task_id) ──┐
Signal threads   ── send_signal(id) ──┼──> SignalStormMode._cond
                                      │      ├─ tasks: dict[task_id, TaskRecord]
                                      │      ├─ ready: deque[task_id] (FIFO)
                                      │      ├─ signal_ids: dict[signal_id, SignalRecord]
                                      │      └─ lifecycle / control_gate
                                      ▼
                          N worker threads claim one task
                                      │
                                      ▼
                          handler(task_id, payload)
                                      │
                                      ▼
                       TaskRecord terminal + metrics + notify
```

所有状态判断和转移都在同一个 `threading.Condition` 保护下完成。锁的获取顺序
就是调用的线性化顺序；worker 执行用户 handler 时不持有锁，因此慢任务不会阻塞
信号应用或其他任务结算。

## 3. 生命周期与控制闸门

模式生命周期：

```
OFF -> ACTIVE -> STOPPING -> CLOSED
```

- `open()` 启动固定数量 daemon worker；重复调用返回同一活动模式。
- `close(timeout_s=10)` 进入 `STOPPING`，拒绝新提交，设置关闭事件，并等待
  `_outstanding == 0`。
- 排空后设置 `CLOSED` 和 worker 退出事件，join worker。
- `OFF` 或 `CLOSED` 上的提交/信号明确抛出 `StormInactiveError`。

控制闸门独立于模式生命周期：

```
            PAUSE                 RESUME
RUNNING ------------> PAUSED ------------> RUNNING
   |                   |                     ^
   | TERMINATE         | RESUME              |
   v                   v                     |
TERMINATED ---------> RUNNING ---------------+
```

- `PAUSED` 和 `TERMINATED` 只阻止 worker 从 `_ready` 领取新任务；已运行任务
  继续到终态，已排队任务不删除、不重新入队。
- `RESUME` 无条件把闸门恢复为 `RUNNING`，因此交错序列中最后一个恢复信号可以
  释放此前的暂停或终止栅栏。
- `close()` 的优雅退出优先级最高：它临时把闸门置为 `RUNNING`，保证暂停状态下
  已受理任务也能在 deadline 内排空。

这里的 `TERMINATE` 表示“当前信号风暴中的终止栅栏/控制意图”，不是销毁任务。
真正的模式退出由显式 `close()` 负责。该区分使 `TERMINATE` 后又到达 `RESUME`
的交错序列仍可确定性恢复。

## 4. 零遗漏与零重复论证

### 4.1 任务身份与准入

`submit` 在锁内先查 `_tasks`：

- 新 ID：检查 `_outstanding < max_outstanding`，创建 `PENDING` 记录，追加到
  FIFO 队尾，递增 outstanding，然后通知 worker。
- 相同 ID 且相同 payload：视为幂等重放，返回已有 `TaskHandle`，不创建记录、
  不入队、不增加执行次数。
- 相同 ID 但 payload 不同：抛 `DuplicateTaskError`，防止同一身份被两个不同任务复用。

因此网络重试、生产者重试或并发重复提交不会产生第二条任务。

### 4.2 单次认领

worker 在锁内执行唯一的状态 CAS：

```text
ready.popleft()
record.status is PENDING
  -> record.status = RUNNING
  -> record.executions += 1
  -> active_workers += 1
```

只有一个 worker 能看到 `PENDING` 并完成转移；后续任何路径都不会再次把该 ID
放入 ready 队列。任务完成时在锁内转为 `DONE` 或 `FAILED`，递减 outstanding
并通知等待者。

### 4.3 信号 exactly-once

每个信号有稳定 `signal_id`。首次信号在锁内生成单调 sequence、应用闸门转移并
保存 `SignalRecord`；重复 ID 直接返回原记录，不再次执行闸门赋值。这样信号重放
不会造成“旧 PAUSE 覆盖新 RESUME”的状态回退。

### 4.4 拒载与恢复

有界 outstanding 防止无限积压：

- `wait=False` 且队列满：立即抛 `RejectedError(reason="capacity")`。
- `wait=True`：在条件变量上等待空位，超过 admission timeout 抛
  `RejectedError(reason="admission_timeout")`。
- 被拒任务没有进入 `_tasks`，调用方使用同一 task ID 重试即可；重试成功后仍由
  第 4.1/4.2 节保证只执行一次。

压力脚本中的过载剖面故意让到达率略高于 8 worker × 10 ms 的服务能力，得到
约 2.7%–2.9% 的边缘拒载，低于 5%；所有被拒 ID 在恢复阶段补投并完成。

## 5. 收敛与延迟度量

收敛时间有两个可执行口径：

- 混沌线程结束并发送最终 `RESUME` 后，`wait_for_all(10)` 的等待时间。
- `close(10)` 从调用到所有任务终态、worker 停止的时间。

两者超过 10 秒都会抛 `StormConvergenceError`，压力脚本据此失败。

延迟使用 `PercentileTracker` 保存纳秒样本并计算最近秩线性插值 p99：

- admission：`submit` 调用开始到准入成功或拒绝返回，包含有界等待。
- signal apply：`send_signal` 进入到状态记录完成。
- queue wait：`started_ns - admitted_ns`。
- execution：handler 运行时间。
- end-to-end：`finished_ns - admitted_ns`。

主混沌剖面使用约 1200 个轻量任务和 1300 个随机信号；过载剖面使用 660 个
10 ms handler 任务制造可控排队。当前环境实测所有 p99 均低于 300 ms，
报告保存在 `artifacts/acceptance-report.json`。

## 6. 验证矩阵

| 场景 | 覆盖点 |
| --- | --- |
| 未开启即提交/发信号 | `StormInactiveError`，显式模式边界 |
| 32 线程同 ID 提交 | 仅 1 个新任务、31 次幂等重放、handler 一次 |
| PAUSE 后提交 | ready 保留、worker 不领取、RESUME 后 FIFO 排空 |
| TERMINATE 后提交 | 闸门关闭但任务不丢，RESUME 后完成 |
| 重复信号 ID | 原记录返回，旧闸门不重放 |
| 队列满 + 阻塞 worker | 稳定 capacity/admission_timeout 拒绝，释放后同 ID 重试成功 |
| close 时有在途任务 | close 线程阻塞到 handler 完成，10 秒内收敛 |
| 暂停中 close | close 覆盖闸门并排空 |
| 4 个种子混沌 | 每种子数百任务/信号，账本 missing/duplicate 均为 0 |
| CLI 全量门禁 | 50 项检查、JSON 报告、退出码 0 |

## 7. 已知边界

- 去重表和任务表位于进程内存；本实现证明单进程内信号交错下的精确一次执行。
  若要求进程崩溃或多副本下的外部副作用 exactly-once，需要把 task ID 去重标记
  与副作用放入同一事务（例如 SQLite/WAL 或持久化 outbox）。
- p99 门禁对应仓库提供的压力剖面和受控暂停窗口；无限长 PAUSE 会让任务端到端
  延迟包含等待时间，不应把它误判为调度开销。
- 拒载率是容量规划口径下的结果；对任意无限到达流，任何有界系统都必须拒载或
  无限排队，本实现选择显式、可重试且比例可观测的有界拒载。
