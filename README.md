# 主动-主动切流：跨双写集群冲突裁决

本仓库实现主动-主动（active-active）切流场景下的**冲突裁决模式**：同一业务键在
两套写集群（`write-cluster-a` / `write-cluster-b`）上的并发修改，被裁决为**唯一且
可解释**的最终结果。

## 验收指标（百万冲突样本）

| 指标 | 门槛 | 结果 |
| --- | --- | --- |
| 确定率（determinism rate） | 100% | 100%（1,000,000 / 1,000,000） |
| 重复写（duplicate write effects） | 0 | 0 |
| p99 延迟 | ≤ 300 ms | 远低于门槛（详见报告） |
| 冲突确认延迟 | 可延后，≤ 10 s | 恰在截止时间确认 |
| 已确认结果 | 不得被静默改写 | 确认后封存（sealed），迟到写拒绝 |

完整数据见 `artifacts/conflict-acceptance-report.json`。

## 设计

- `arbitration/policy.py` — 确定性裁决策略。全序排序键：
  `causal_generation`（因果后继优先）→ `event_time_ms`（HLC 物理分量）→
  `logical_clock`（HLC 逻辑分量）→ `write_id`（唯一写标识最终裁决）。
  纯函数：与候选到达顺序、集群、墙钟无关；每个决策附带中文解释与
  `decision_hash`。
- `arbitration/engine.py` — 裁决引擎。按业务键+修订号归组冲突窗口；
  `write_id` 幂等去重（同写同载重放返回原受理，同写异载拒绝 409）；
  每个冲突 case 恰好一次决策、恰好一次生效；确认后 case 封存，
  新一轮（更高 revision）开启新 case 且保留旧决策。
- `arbitration/ledger.py` — JSONL 台账。决策与生效记录落盘，重启重放后
  决策不变、生效不重复（崩溃窗口内缺失的生效记录恢复时恰好补一次）。
- `arbitration/scheduler.py` — 确认调度器。在 `首次提交 + confirmation_delay_ms`
  （上限 10 秒）截止点确认到期 case。
- `arbitration/http_server.py` — HTTP API：`POST /writes`、`POST /confirm`、
  `GET /cases/<case_id>`、`GET /stats`；封存/写标识冲突返回 409，未知 case 返回 404。
- `arbitration/benchmark.py` — 验收基准：生成确定性冲突样本（10 种模式覆盖
  物理时间、逻辑时钟、写标识裁决、同负载、因果后继等情形），提交主写+重复重放，
  确认并逐样本重放策略校验确定性。

## 运行

```bash
# 单元测试（27 个用例）
python3 -m unittest discover -s tests

# 冒烟（2,000 样本）
python3 -m arbitration.benchmark --samples 2000 --output artifacts/smoke-report.json

# 百万样本验收
python3 -m arbitration.benchmark --samples 1000000 --output artifacts/conflict-acceptance-report.json
```

基准退出码：全部验收门通过为 0，否则为 1。
