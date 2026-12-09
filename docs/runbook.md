# 上线 Runbook

## 切前检查

1. 记录主题分区数、源端保留消息量和消费组已提交位点。
2. 确认目标集群主题为空，且分区数与源端一致。
3. 用最坏情况流量跑容量预检：

```bash
python3 -m topic_migration.cli \
  --plan-only \
  --backlog 1000000 \
  --baseline-rate 5000 \
  --throughput-factor 0.75 \
  --incoming-rate 500 \
  --budget-seconds 600
```

4. 要求 `capacity_ok=true`。若基线不足 2,222 msg/s（无迁入流量时），先扩容
   或降低积压后再迁移。
5. 预演一次目标端幂等写入和消费位点翻译，确认生产端 `msg_id` 稳定。

## 切换步骤

1. 启动回填，监控复制速率和分区 lag；任何分区不得出现乱序追加。
2. 回填追平后冻结源主题写入，记录冻结水位。
3. 排空尾差，确认每个分区 `source_hw == frozen_hw == target_hw`。
4. 暂停消费组，等待在途批次完成 ack，再读取已提交位点。
5. 验证已确认前缀完整存在于目标；验证失败则恢复源消费组并终止切换。
6. 初始化目标消费组位点，原子切换活动集群。
7. 恢复目标消费，解除源端冻结，按新拓扑恢复生产写入。
8. 运行验证，要求以下结果全部为 true：

```json
{
  "catch_up_under_10_minutes": true,
  "zero_acked_loss": true,
  "zero_offset_disorder": true,
  "duplicate_rate_below_0.01_percent": true,
  "throughput_at_least_75_percent": true,
  "complete_topic_copy": true
}
```

## 监控指标

- `migration_backlog_remaining`：各分区未复制消息数，必须单调下降。
- `migration_copy_rate`：有效复制速率，不得持续低于基线 75%。
- `consumer_committed_offset`：消费位点只允许增加。
- `duplicate_delivery_total / delivery_total`：重复交付率，必须严格小于
  0.0001。
- `acked_missing_on_target`：必须恒为 0。
- `source_hw_after_freeze`：冻结后必须保持不变。

## 失败处置

- **容量预检失败**：不启动迁移；扩容、限流或等待积压下降后重新预检。
- **冻结后仍写入**：终止本次迁移，恢复源消费与写入，排查未受控的生产端。
- **已确认消息缺失**：恢复源消费组，禁止切换；先做目标端完整性修复。
- **位点回退**：立即停止切换；以源端已提交位点为唯一真值重新对账。
- **重复率超限**：停止目标消费，按 `msg_id` 幂等账本定位重复来源。

## 验收命令

```bash
python3 -m unittest discover -s tests -v
python3 -m topic_migration.cli --backlog 1000000 > migration-report.json
```

`migration-report.json` 中 `ok` 必须为 `true`，且
`report.elapsed_seconds < 600`、`report.acked_lost == 0`、
`report.offset_disorders == 0`、`report.duplicate_rate < 0.0001`。
