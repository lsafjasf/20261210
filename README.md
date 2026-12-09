# 多阶段检查点在线恢复

纯 Python 标准库实现的多阶段组处理检查点原型。处理位置只在一个组的
全部阶段完成并原子提交后前进；进程在任意阶段、效果提交前后或取消边界
退出后，都能从磁盘检查点安全重入。

## 快速验证

```bash
python3 -m unittest discover -s tests -v
python3 acceptance.py --quick
python3 acceptance.py
```

`acceptance.py` 会写入 `artifacts/acceptance-report.json`。完整模式使用
16 MB 逻辑状态、61,440 条交付和 240 个组发布，并对 8 个真实子进程断电点
逐一执行“崩溃 → 新进程恢复 → 全量校验”。

## 手动运行

```bash
python3 -m checkpoint_recovery.cli run \
  --root .tmp/demo --groups 24 --records 64 --value-size 128

python3 -m checkpoint_recovery.cli recover \
  --root .tmp/demo --groups 24 --records 64 --value-size 128 --deadline 15
```

注入断电点：

```bash
python3 -m checkpoint_recovery.cli run --root .tmp/crash \
  --groups 6 --records 32 --value-size 128 \
  --crash-point deliver_effects_committed --crash-group 2
# 进程以 87 退出后执行同参数 recover
```

## 模块布局

- `checkpoint_recovery/checkpoint.py`：校验和、临时文件、fsync、`os.replace`
  原子检查点；只保存已提交位置和当前组的阶段游标。
- `checkpoint_recovery/processor.py`：有序阶段编排、任意游标恢复、协作取消、
  15 秒预算和恢复报告。
- `checkpoint_recovery/sink.py`：SQLite 事务型幂等效果表，重复确定性键不产生
  第二条效果。
- `checkpoint_recovery/pipeline.py`：三阶段参考管线 `validate → deliver →
  publish`，以及确定性工作负载和全量校验。
- `checkpoint_recovery/faults.py`：精确到协议点的断电注入。
- `checkpoint_recovery/cli.py`：真实子进程运行/恢复入口。
- `tests/test_checkpoint_recovery.py`：9 个单元/集成测试。
- `acceptance.py`：崩溃矩阵、取消、连续半完成链、规模和性能门禁。
- `DESIGN.md`：协议、故障矩阵、存储口径和生产映射。

## 核心不变量

1. `committed_position` 只在 `stage_cursor == stage_count` 后由
   `commit_group` 原子推进。
2. 每个阶段完成后才写入阶段游标；已完成阶段在恢复时不会再次执行。
3. 阶段效果先在一个事务中写入幂等效果表，再推进阶段检查点。
4. 检查点采用 temp + fsync + rename + 目录 fsync，尾部或替换中途损坏不会
   留下半份有效检查点；校验和拒绝篡改。
5. 取消只在阶段边界或阶段内检查点停止；重新运行 `recover()` 即可继续。

参考管线的副作用是带 `delivery:<group>:<record>` 和
`publish:<group>` 键的事务行。真实外部系统应使用相同幂等键、事务 outbox
或可重放资源；普通非幂等计数器无法在任意断电窗口下保证一次语义。

## 完整验收结果

以下数字来自本机 `python3 acceptance.py`，报告保存在
`artifacts/acceptance-report.json`：

| 验收项 | 结果 | 门禁 |
| --- | --- | --- |
| 8 个断电点真实子进程恢复 | 全部返回码 0，效果计数精确 | 重复/漏处理为 0 |
| 单场景恢复子进程墙钟 | 最大约 0.246 s | ≤ 15 s |
| 确定性取消后恢复 | 7,680 条交付、60 个发布精确 | 零重复、零遗漏 |
| 16 轮连续半完成链 | 每轮均命中并恢复，384 条交付精确 | 收敛成功 |
| 16,220,160 字节状态中点崩溃恢复 | 墙钟约 2.666 s | ≤ 15 s |
| 检查点额外存储 | 262 B / 16,220,160 B ≈ 0.0016% | ≤ 10% |
| 多阶段检查点写入中位延迟 | 2.673 ms，基线 2.637 ms | 慢化 ≤ 20% |

存储口径：`state_bytes` 是确定性工作负载中记录 ID 与 payload 的逻辑字节数；
`checkpoint_bytes` 只统计 `checkpoint/` 下的原子检查点文件。SQLite
`effects.db` 是幂等副作用/处理结果存储，对应真实系统的下游状态或幂等表，
不是多阶段游标检查点的元数据副本。检查点本身不复制整组状态，因此开销为
O(当前组阶段元数据)，稳态后仅约 250–260 字节。

## 编程接口

```python
from pathlib import Path
from checkpoint_recovery import CheckpointStore, GroupProcessor
from checkpoint_recovery.pipeline import build_workload, CheckpointPipeline

workload = build_workload(group_count=32, records_per_group=128, value_size=128)
with CheckpointPipeline("runtime/checkpoint-demo", workload) as pipeline:
    report = pipeline.recover(deadline_seconds=15.0)
    assert pipeline.verify()["ok"]
```

自定义阶段可直接使用 `CheckpointStore` 与 `GroupProcessor`；阶段函数返回
`StageOutcome(digest=..., effects=...)`，由编排器在阶段检查点前事务化提交效果。

## 运行要求

- Python 3.10+，仅使用标准库（`sqlite3`、`json`、`pathlib`、`subprocess` 等）。
- 建议在可 fsync 的本地文件系统运行；测试运行目录默认位于仓库 `.tmp/`。
- 若 `/tmp` 已满，可设置 `TMPDIR=$PWD/.tmp`，验收脚本也会把临时目录放在
  仓库 `.tmp/acceptance/`。
