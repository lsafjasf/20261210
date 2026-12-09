# 安全故障接管控制器

该仓库实现一个复制感知的故障接管状态机，用于在主集群故障后安全提升备集群：

- 冻结旧主写权限时，原子读取“已确认写”高水位，作为唯一允许的提升目标。
- 只有备集群已收到该 WAL 且 `applied_lsn >= target_lsn` 时才授予写权限。
- 全量写提交与冻结共用同一把锁，已确认写不会落在快照与栅栏之间。
- 通过单调递增 epoch 栅栏旧主写入；旧任期请求即使恢复也无法再次提交。
- 预测或实际追平超过 8 秒、WAL 缺失、备库不健康时一律 fail closed，不提升。
- 写权限授予后继续验证读 p99，整个接管硬期限为 15 秒。

## 核心约束

| 约束 | 实现 |
| --- | --- |
| 已确认写丢失 = 0 | `target_lsn` 是持久化确认水位，提升前强制应用追平 |
| 双主写入 = 0 | `WriteAuthority` 在同一临界区冻结旧主并递增 epoch |
| 接管 <= 15 s | `FailoverConfig` 拒绝更大的配置，控制器使用单调时钟硬截止 |
| 拒写等待 <= 8 s | 安全窗口预测必须包含余量并在 8 秒内完成，否则不提升 |
| 恢复后读 p99 <= 200 ms | 提升后持续探测，未达标则不返回成功 |

## 使用

```python
from failover import (
    AcknowledgedWrite,
    DurableWriteLedger,
    FailoverConfig,
    FailoverController,
    WriteAuthority,
)

ledger = DurableWriteLedger("/var/lib/failover/acknowledged-writes.jsonl")
authority = WriteAuthority(ledger)
authority.grant_initial("primary-a", epoch=1)

# 正常提交路径：返回 True 后才可向客户端确认成功。
accepted = authority.acknowledge(write, "primary-a", authority.current_epoch)

# probe(cluster_id) 必须返回 applied_lsn、received_lsn、回放速率和读 p99。
controller = FailoverController(
    authority,
    probe=replication_probe,
    config=FailoverConfig(
        write_reject_budget_s=8.0,
        takeover_budget_s=15.0,
        read_p99_budget_ms=200.0,
    ),
)
result = controller.takeover("standby-b")
if not result.success:
    # 不提升。保持旧主冻结，由人工处理 WAL 或容量问题。
    alert(result.reason)
```

生产接入时，`probe` 应读取复制状态与读延迟监控；`AcknowledgedWrite` 的持久化
记录应与真实提交路径共用事务或 WAL，替代示例中的本地 JSONL。

## 验证

```bash
python3 -m unittest discover -s tests -v
python3 -m failover.demo
```

测试覆盖原子冻结与确认写竞态、水位重启恢复、追平成功、WAL 缺失、超过 8 秒
容量不足、旧主任期写拦截，以及提升后的读 p99 校验。
