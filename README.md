# 20261210

校验树局部隔离能力：归档局部损坏不再拖垮整棵校验树。损坏被精确隔离
到 `(对象, 块)` 坐标，健康对象读取成功率 100%，坏块定位准确率 100%，
带退避重试的局部修复在 5 分钟截止时间内完成恢复。设计细节见
[DESIGN.md](DESIGN.md)。

## 能力

- 对象/子树级校验：`IsolatedReader` 只验证被读取的对象/块。
- 根因精确定位：`TreeScanner` 一次扫描找全所有坏块，无误报、无遗漏。
- 并发隔离读：健康读取风暴与损坏探测并发执行，互不连带。
- 重试修复：`RepairManager` 并行修复、指数退避、整块原子替换、
  修复后哈希复检，单块失败不阻断其它修复。
- 旧策略对照：`LegacyWholeTreeReader` 复现"一处损坏、全树拒绝读取"。

## 快速开始

```python
from verificationtree import (
    VerificationArchive, IsolatedReader, TreeScanner,
    FaultInjector, RepairManager, ReplicaRepairSource,
)

objects = {f"obj-{i}": [b"..." for _ in range(4)] for i in range(6)}
archive = VerificationArchive.build(objects, block_size=256)
healthy_copy = {c: archive.store.get(*c) for c in archive.store.coordinates()}

FaultInjector(archive, seed=1).inject(fault_count=3, max_faults_per_object=2)

reader = IsolatedReader(archive)          # 健康对象照常读取
scan = TreeScanner(archive).scan()        # 精确定位全部坏块坐标

source = ReplicaRepairSource(
    healthy_copy, flaky_failures={c: 2 for c in scan.coordinates}
)
report = RepairManager(archive, source, deadline_ms=300_000).repair(
    scan.locations
)                                       # 退避重试 + 原子修复
assert report.success and TreeScanner(archive).scan().is_clean
```

## 验证

```bash
python3 -m unittest discover -s tests -v
python3 scripts/acceptance.py             # 写出 artifacts/acceptance-report.json
python3 scripts/acceptance.py --seeds 1 2 3 7 42 \
    --output artifacts/multi-seed-report.json
```

验收 SLO（默认种子 1）：

- 健康对象读取成功率 100%（64 次尝试，含修复期间 48 次并发读）。
- 损坏定位准确率 100%（与注入坐标精确集合相等）。
- 3 个坏块全部修复，每块 2 次瞬时失败重试，恢复耗时远低于 5 分钟。
- 旧策略对照场景 4 次读取全部失败，整树坍塌被稳定复现。
