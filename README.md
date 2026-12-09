# 在线分片拆分迁移（可回退）

旧分片与新分片同时承载数据库访问的在线迁移内核，支持双写、后台回填、
秒级切换与回退，并保证主键归属唯一收敛：零键遗漏、零重复/冲突写。

## 结构

- `shard_split/storage.py` — 带锁分片存储；代际令牌栅栏、幂等键、
  单调版本 last-writer-wins、墓碑与写入分类统计。
- `shard_split/migrator.py` — 迁移状态机（`old_only → dual_write →
  migrating → cut_over / rolled_back`）、双写路由、分区游标回填、
  对账修复、切换与回退；在途写遇到拓扑翻转时用新令牌/新版本有界重试。
- `shard_split/audit.py` — 双分片对账：遗漏、版本分歧、归属冲突、
  重复主键与写令牌冲突，外加最近秩百分位。
- `shard_split/workload.py` — 并发读写负载工作器，记录吞吐与延迟。
- `run_acceptance.py` — 验收驱动，输出
  `artifacts/shard-migration-report.json`。
- `tests/` — 存储原语、状态机、并发收敛与审计的单元测试。

## 运行

```bash
python3 run_acceptance.py
python3 -m unittest discover -s tests
```

## 门禁（SLO）

- 切换 ≤ 10 s，回退 ≤ 5 s（计时段只包含代际翻转本身）。
- 迁移 ≤ 30 min，吞吐下降 ≤ 20%，查询 p99 ≤ 120 ms。
- 切换后零键遗漏；主键归属唯一；零重复写与零写令牌冲突。

所有门禁通过时 `run_acceptance.py` 退出码为 0，报告中
`gates.all_passed = true`。
