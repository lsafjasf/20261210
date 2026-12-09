# 多阶段在线检查点恢复设计

## 1. 目标与约束

题面要求检查点支持多阶段在线恢复：处理位置只能在整组状态完成后前进，
并可从任意阶段安全重入；连续半完成、断电和取消恢复下，重复副作用与漏处理
均为零；恢复限时 15 秒；检查点写入允许比简单游标写入慢 20%；额外存储不超过
状态量的 10%。

本实现用零第三方依赖 Python 标准库给出可运行参考，并用真实子进程崩溃、
故障点注入、取消和规模基准验证这些约束。

## 2. 核心模型

处理流被划分为连续的组 `G1..Gn`。每个组包含若干有序阶段，参考管线为：

1. `validate`：校验记录 ID 唯一性并计算整组摘要，不产生外部副作用。
2. `deliver`：为每条记录生成确定性交付效果键，事务写入幂等效果表。
3. `publish`：为整组生成发布效果键，写入组摘要。

每个组有一个单调处理位置 `position = group_id * records_per_group`。
全局检查点包含：

- `committed_group_id` / `committed_position`：最后一个完整提交的组。
- `pending`：当前组的 `group_id`、`position`、`stage_cursor`、阶段摘要。
- `format`、`generation`、`updated_at` 和 SHA-256 `checksum`。

检查点只保留一个 pending 组；已提交组的阶段记录立即被新检查点覆盖。因此
检查点元数据不随历史组数线性增长。

## 3. 状态机与提交顺序

```text
空闲/已提交 G(k)
  │ begin_group: 原子写 pending(G(k+1), cursor=0)
  ▼
阶段 0 执行
  │ 效果事务提交（如有）
  │ mark_stage_completed: 原子写 cursor=1 + digest
  ▼
阶段 1 执行
  │ 效果事务提交
  │ mark_stage_completed: 原子写 cursor=2 + digest
  ▼
阶段 2 执行
  │ 效果事务提交
  │ mark_stage_completed: 原子写 cursor=3
  ▼
READY_TO_COMMIT(pending cursor=stage_count)
  │ commit_group: 原子写 committed=G(k+1), pending=null
  ▼
已提交 G(k+1)
```

关键顺序是“阶段效果持久化 → 阶段游标持久化”和“全部阶段游标完成 → 全局
位置提交”。处理位置不会在某个阶段完成后提前前进。

检查点文件写入使用：

```text
同目录临时文件 → write → flush → fsync(file) → os.replace → fsync(dir)
```

`os.replace` 对同目录文件是原子替换；即使断电发生在临时文件写入或替换
前后，`checkpoint.json` 要么是旧完整版本，要么是新完整版本。加载时校验
JSON 结构和 SHA-256，损坏会明确报 `CheckpointCorrupt`，不会把半份状态
当作有效游标。

## 4. 任意阶段重入

恢复时构造新的 `CheckpointStore` 和 `GroupProcessor`：

- 若无 `pending`，从 `committed_group_id + 1` 继续。
- 若有 `pending`，读取 `stage_cursor`，只执行 `[cursor, stage_count)`。
- 若 `cursor == stage_count`，跳过所有阶段，直接执行幂等 `commit_group`。
- 已标记完成的阶段不会再次调用，因此其纯计算和已提交阶段检查点不会重复。
- 若崩溃发生在阶段执行中、效果提交前或阶段检查点前，游标仍指向上一个
  边界；该阶段会整体重放。

阶段必须是确定性的，且其副作用使用由 `(group_id, stage_index, sequence,
record_id)` 派生的稳定键。参考实现的 `DurableEffectSink.apply_batch`
在一个 SQLite 事务中用主键 `INSERT OR IGNORE` 提交全部效果；重放同一阶段
时已有键被跳过，冲突 payload 会报错而不是静默覆盖。

## 5. 故障窗口与结果

验收矩阵覆盖以下精确点，并在独立子进程中用退出码 87 模拟立即断电：

| 崩溃点 | 磁盘状态 | 恢复行为 |
| --- | --- | --- |
| `group_begin` | pending cursor=0 | 从阶段 0 重放整组 |
| `validate_start` | 同上 | 阶段 0 重放 |
| `validate_checkpointed` | cursor=1 | 从 deliver 开始 |
| `deliver_effects_committed` | deliver 效果已事务提交，cursor=1 | 重放 deliver；主键去重 |
| `deliver_checkpointed` | cursor=2 | 从 publish 开始 |
| `publish_effects_committed` | publish 已提交，cursor=2 | 重放 publish；主键去重 |
| `publish_checkpointed` | cursor=3，尚未 commit | 跳过阶段，直接提交位置 |
| `group_committed` | 新位置已原子提交 | 从下一组继续 |

此外，连续崩溃链按 8 个点循环 16 轮：每轮新进程/新编排对象打开同一目录，
恰好推进一个协议边界；最终校验所有记录和发布各一次。

### 正确性论证

- **不漏处理**：组只有在 `commit_group` 成功后才会被视为已提交；任何未提交
  组都保留 `pending` 或可由连续游标定位。恢复循环处理所有大于
  `committed_group_id` 的组，因此崩溃时未完成的组一定会再次进入。
- **不重复有效副作用**：阶段游标保证已完成阶段不重跑；游标前的崩溃重放
  依赖确定性效果键和事务型幂等表。效果与去重记录在同一事务提交，不存在
  “去重标记成功但效果丢失”或“效果提交但去重不可见”的本地窗口。
- **位置不倒退/不越界**：检查点校验和防止文件损坏；提交身份包含
  `group_id` 与 `position`；编排器要求组 ID 连续且 pending 身份匹配。
- **取消安全**：`CancelToken` 是协作式信号。阶段内可检查取消；阶段成功并
  写入游标后，编排器在进入下一阶段/提交前再检查一次。取消后检查点仍位于
  最近持久边界，`recover()` 可继续。

对于不能参与本地事务的外部副作用，生产实现应把效果放入事务 outbox 或使用
资源侧幂等键（如消息 ID、请求 ID、fencing token）。本原型证明的是检查点
协议与幂等重放组合；不能把任意非幂等计数操作在“效果后、去重前断电”窗口
下自动变成一次语义。

## 6. SLO 与计量

- **恢复限时 15 秒**：`GroupProcessor.run(deadline_seconds=15)` 在组和阶段
  边界检查单调时钟，超时抛 `RecoveryBudgetExceeded`。验收用子进程墙钟测量，
  完整规模（240 组 × 256 条 × 256 B，16.2 MB 状态）中点崩溃后恢复约
  2.67 秒。
- **写入可慢 20%**：基准用相同原子 durable 写原语比较最小游标文件与完整
  多阶段检查点；完整模式 300 次交替/顺序测量的中位慢化比约 1.014，门禁
  为 ≤ 1.20。
- **额外存储 ≤ 10%**：检查点不复制状态，只保存当前组游标和摘要；完整规模
  检查点文件 262 B，相对 16,220,160 B 逻辑状态约 0.0016%。验收门禁为
  `checkpoint_bytes / state_bytes <= 0.10`。

## 7. 测试与验收地图

- `tests/test_checkpoint_recovery.py`
  - 检查点往返、校验和篡改、不完整提交拒绝。
  - 8 个崩溃点的进程内重启矩阵与二次幂等恢复。
  - 12 轮连续半完成收敛。
  - 取消后从下一阶段继续且已完成阶段不重跑。
  - 恢复预算超时。
  - 真实 `python -m checkpoint_recovery.cli` 子进程断电恢复。
  - 64 组规模下 15 秒与 10% 存储门禁。
- `acceptance.py`
  - 真实子进程 8 点矩阵。
  - 确定性取消场景。
  - 16 轮连续崩溃链。
  - 16 MB 状态中点崩溃规模恢复。
  - 检查点写入开销基准。
  - 输出 `artifacts/acceptance-report.json`，任一硬门禁失败返回非零。

## 8. 生产映射

| 原型组件 | 生产对应 |
| --- | --- |
| `checkpoint.json` 原子文件 | etcd/Consul 事务、Postgres 检查点行、对象存储条件写 |
| 阶段游标与摘要 | 检查点表 `(group_id, stage, cursor, digest, epoch)` + CAS |
| SQLite 幂等效果表 | 唯一键幂等表、事务 outbox、消息去重表 |
| 确定性阶段函数 | 可重放算子、WAL/状态机、带版本的 stage handler |
| `CrashPlan` 退出 | kill -9、容器重启、断电模拟和混沌测试 |
| `CancelToken` | context cancellation、优雅停止、leader lease 失效 |
| 15 秒 deadline | 恢复 SLO、分阶段预算和超时告警 |

生产部署还应增加检查点副本/校验、单恢复者锁或 leader fencing、跨节点效果
幂等键保留期，以及恢复指标（恢复耗时、阶段重放次数、重复键拦截数、检查点
字节/状态字节比）。
