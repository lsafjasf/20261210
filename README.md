# LiveCut — 同入口双库双 MQ 在线迁移

同一服务入口（Frontdoor）支持两套独立数据库与消息队列之间的在线迁移，
双写切流交付。全部质量门禁由 `benchmark.py` 验证，结果见
`artifacts/benchmark.md` / `artifacts/benchmark.json`。

## 架构

- `livecut/stores.py` — 两套独立 DB / MQ；行携带单调递增 revision，
  写入为条件写（仅更高 revision 生效），MQ 按 msg_id 幂等去重；支持故障注入。
- `livecut/frontdoor.py` — 唯一服务入口，三种模式：`source`（基线）→
  `dual`（双写，源/目标并发扇出）→ `target`（切流后）。目标侧故障写入
  outbox，不在入口暴露失败。
- `livecut/relay.py` — outbox + 后台中继：批量重放、失败重试，
  保证目标侧最终一致且不产生重复/覆盖。
- `livecut/backfill.py` — 回填：双写期间扫描源侧全量数据，条件写应用到
  目标侧，与前端双写竞争时旧 revision 自动落败，杜绝主键静默覆盖。
- `livecut/cutover.py` — 切流协调：排空 outbox → 校验零待决 → 原子翻转到
  `target` 模式。
- `livecut/integrity.py` — 交付校验：全量比对 DB 行与 MQ 消息流（差异为零），
  冲突探针证明外来行/同 revision 行不会被静默覆盖。

## 运行基准

```bash
python3 benchmark.py
```

## 门禁（全部 PASS）

| 门禁 | 目标 |
|---|---:|
| 吞吐比（双写/基线） | ≥ 0.80 |
| 切流耗时 | ≤ 10s |
| 回填延长 | ≤ 300s |
| 前后数据差异 | 0 |
| 主键静默覆盖 | 0 |
| 写失败率 | < 0.1% |
