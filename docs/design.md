# 设计与实现说明

## 组件映射

| 仿真组件 | 生产映射 |
| --- | --- |
| `Cluster` | 独立 broker 集群及其元数据服务 |
| `PartitionLog` | 主题分区日志与高水位 |
| `Message.msg_id` | 生产端生成的全局幂等键 |
| `TopicMigrator` | 迁移编排器 / 控制面 |
| `ConsumerGroup.positions` | 消费组已提交位点 |
| `MigrationPlan` | 容量预检与变更单参数 |

仓库不依赖真实 broker SDK。`TopicMigrator` 的公开方法对应控制面动作，
`PartitionLog.append_once` 对应生产端的幂等写入接口，`ConsumerGroup.commit`
对应位点提交接口。接入真实集群时替换这些存储适配器即可，状态机与验收逻辑
保持不变。

## 状态机

```text
PRECHECK -> BACKFILL -> FROZEN -> TAIL_DRAINED -> CUTOVER -> VERIFIED
                 \           \             \
                  +-----------+-------------+-> ROLLED_BACK (仅切换前)
```

- `PRECHECK`：容量、分区、目标空主题和参数校验失败时拒绝开始。
- `BACKFILL`：并发按分区复制，但同一分区内严格顺序追加。
- `FROZEN`：记录各分区冻结水位；此后任何源端写入都会使迁移失败。
- `TAIL_DRAINED`：冻结水位前的记录全部落目标。
- `CUTOVER`：暂停消费组，验证已确认前缀，翻译位点并切换活动集群。
- `VERIFIED`：全部 SLA 项通过；否则报告失败，不进入完成态。

## 位点翻译

源 offset 与目标 offset 不假设数值相等。对每个分区：

```text
source checkpoint = S
translated checkpoint =
    S == 0 ? 0 : target_offset(source_message[S - 1]) + 1
```

切换前必须验证源分区 `[0, S)` 内每条消息的目标端 `msg_id` 都存在。
这样目标端不会再次消费已确认记录，也不会跳过未确认记录。

## 容量模型

```text
effective_rate = baseline_rate * throughput_factor
net_rate       = effective_rate - incoming_rate
catch_up_time  = backlog_messages / net_rate
```

- `throughput_factor` 最小允许值为 0.75；
- `catch_up_time` 必须不超过 600 秒；
- 当 `incoming_rate >= effective_rate` 时预检必然失败；
- 计划容量按全部保留消息计算，不只按消费 lag 计算，避免低估复制量。

## 失败处理

| 失败点 | 行为 |
| --- | --- |
| 容量不足 | 预检拒绝，不改动目标集群 |
| 目标已有数据 | 拒绝开始，避免覆盖或位点歧义 |
| 冻结后源端继续写入 | 尾差排空失败，不切换 |
| 已确认消息未落目标 | 切换前失败，消费组恢复到源端 |
| 位点回退尝试 | 抛出错误并计入位点错乱 |
| 重复率超限 | 验证失败，不进入完成态 |

切换完成后不做自动回滚。若目标端已恢复生产写入，回滚需要单独的双写和位点
对账方案，不能简单切回源端。

## 已知边界

- 目标主题必须是空主题；初始空目标可消除源/目标 offset 基数差异。
- 仿真以虚拟时间计算追平耗时，不模拟网络抖动和 broker 限流。
- 生产接入时，`msg_id` 必须由生产端生成并随消息持久化，不能在迁移时重算。
- 消费组暂停必须等待在途批次完成 ack，再读取已提交位点。
