# 消费位置存储渐进接管设计

## 目标与约束

消费位置（committed offset）从旧群组（legacy group）存储渐进接管到新存储。
接管期间及之后必须满足：

| 约束 | 阈值 | 机制 |
| --- | --- | --- |
| 位置只前进或停住 | 单调，回退为零 | 服务端 CAS + epoch 围栏 |
| 跳读（跳过未消费消息） | 0 | 连续性校验 `new == expected + consumed` |
| 重复消费率 | ≤ 0.01% | 切换前收紧在途窗口 + 幂等提交键 |
| 百万积压恢复 | ≤ 10 min（≥ 1667 msg/s） | 批量拉取 + 异步批量提交 |
| 位置查询 p99 | ≤ 100 ms | 单点读 + 读缓存 |
| 旧群组存活 | ≤ 15 min | 封存后硬 TTL，到期销毁 |
| 新旧同时推进不同位置 | 禁止 | 单写者：epoch 围栏互斥 |

## 核心概念

- **逻辑位置**：`(group, partition)` 上已确认消费的最大连续 offset。
  消费者只能把它推进 `consumed` 条（连续）或保持不变。
- **epoch**：每次接管/回滚产生的单调递增代际号。存储只接受
  `epoch == current_epoch` 的写；其余一律拒绝（fencing）。
- **单写者**：任一时刻只有一个存储（旧群或新存储）持有某
  `(group, partition)` 的写权，由协调器在切换时原子移交。

## 接管协议（按 group-partition 滚动）

1. **SNAPSHOT**：对旧群做高水位读，取得 `(offset, old_epoch)` 快照。
2. **SEAL**：封存旧群——旧群进入 `SEALED`，拒绝一切新提交
   （返回 `FencedError`），在途提交以快照点截断。
3. **INIT**：以快照位置在新存储初始化 `(offset, epoch = old_epoch + 1)`，
   写入来源标记 `source=legacy` 便于审计。
4. **SWITCH**：协调器把该分区的写权指向新存储，消费者恢复消费，
   从封存位置继续，只允许连续前进。
5. **DRAIN**：旧群保留只读副本（供回滚与对账），启动 15 分钟硬 TTL。
6. **DONE**：TTL 到期旧群销毁；期间若未回滚则接管完成。

回滚是接管的逆操作：封存新存储，把当前位置写回旧群并递增 epoch，
重新激活旧群。任意方向都满足单写者，因此新旧永远不会同时推进
不同位置。

## 不变量的服务端强制

新存储的提交接口为：

```
commit(group, partition, epoch, expected, new_offset, consumed) -> CommitResult
```

服务端校验（全部满足才落盘）：

- `epoch == current_epoch` —— 否则 `FencedError`（旧代际写者被围栏）。
- `new_offset == expected` —— 幂等重放，视为"停住"，直接成功。
- `new_offset == expected + consumed` 且 `expected == 当前位置`
  —— 连续前进；否则：
  - `new_offset < 当前位置` → `RegressionError`（禁止回退）；
  - `new_offset > expected + consumed` → `SkipError`（禁止跳读）；
  - `expected != 当前位置` → `ConflictError`（CAS 失败，客户端重读重试）。
- `new_offset <= partition 高水位` —— 不得超过日志末端。

## 重复消费率 ≤ 0.01% 的保障

重复只可能来自切换窗口内的在途消息（已拉取未提交）。控制手段：

1. **切换前收紧**：进入 SNAPSHOT 前，消费者切到同步提交并把
   在途窗口压到 `W` 条；重复上界即 `W`。
2. **幂等提交键**：`(group, partition, epoch, offset)` 唯一，
   重试不产生二次推进。
3. **预算校验**：`W / 窗口期消费量 ≤ 0.01%`。例如窗口期消费 100 万条，
   则在途窗口须 ≤ 100 条。仿真测试按此断言。

## 性能设计

- **恢复吞吐**：批量拉取（≥ 500 条/批）+ 异步批量提交，单分区
  吞吐 ≫ 1667 msg/s；百万积压 10 分钟排空留有数量级余量。
- **查询延迟**：位置查询为 `(group, partition)` 单点读，命中内存
  索引；仿真注入存储延迟后验证 p99 ≤ 100 ms。

## 可验证性

`tests/test_takeover.py` 以故障注入仿真验证每条约束：随机重启、
重复投递、旧群迟写、TTL 到期，断言单调性、零跳读、重复率、
单写者、TTL、恢复时间与 p99。运行：`python3 -m unittest discover -s tests -v`。
