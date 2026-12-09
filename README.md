# 多层版本存储 + 跨层全局可见视图

零依赖的 Python 实现（仅标准库），为多层版本化 KV 存储提供跨层全局读视图，
把散落在多个层中的同一 key 的多个版本收敛为唯一的最新结果。

## 架构

层按新到旧排列：

1. **L0 内存层**（`memtable.py`）：可变 Memtable，写入分配单调递增的 `seqno`，
   每个 key 的版本按序保存，二分定位快照可见的最新版本。
2. **不可变磁盘层**（`run.py`）：Memtable 刷盘或 compaction 产出的 sorted run，
   8 KiB 数据块 + 每块首 key 的稀疏索引 + 内存布隆过滤器。点查最多解码一个块。
3. **快照安全 compaction**（`compaction.py`）：多路堆归并后按 key 收敛；
   无活动快照时只保留最新版本（墓碑直接丢弃），有快照时保留快照线两侧各一个版本，
   被替换且仍被快照引用的旧 run 延迟到快照关闭后删除。
4. **全局视图**（`snapshot.py` 的 `GlobalView` / `Snapshot`）：快照固定 `seqno`
   与层集合，读路径按层新到旧查找，首个命中即唯一最新值，旧层不可能返回旧值或重复行。
5. **元数据**（`manifest.py`）：run 清单与下一个 seqno，临时文件 + fsync + rename 原子落盘。

## 读路径如何满足约束

- **旧值命中为零**：层按新到旧遍历，`seqno` 大于快照线的版本在每层内部即被过滤，
  首个命中直接返回，不再访问更旧的层。
- **重复结果为零**：点查天然单值；范围扫描由 `Store.merge_scan` 做有界内存的
  堆归并，按 `(key, -seqno)` 排序，每个 key 只吐出第一条。
- **快照稳定率 100%**：快照持有层对象引用，compaction 只新增 run、不就地修改，
  被引用的旧 run 通过 `obsolete` 注册表保留文件直到快照释放。
- **单次读额外内存 < 4 MiB**：点查只分配一个 8 KiB 块级缓冲；扫描为流式归并，
  不物化 key 集合（基准实测点查峰值约 9 KiB、全量流式扫描峰值约 120 KiB）。
- **compaction 吞吐**：归并逐条流式处理、builder 按块刷盘；收敛减少了输出写入量，
  对照同等 I/O 的归并写盘基线吞吐不降反升（基准比率约 1.3–1.4，门槛为 >= 0.8）。

## 使用示例

```python
from versionstore import Store

with Store("/data/store", memtable_entries=10_000) as store:
    store.put(b"k", b"v1")
    store.put(b"k", b"v2")
    store.global_view.get(b"k")          # b"v2"，跨层收敛后的唯一最新值
    store.global_view.scan(b"a", b"z")   # 每个 key 一行，无重复

    with store.snapshot() as snap:       # 固定一致性视图
        snap.get(b"k")                   # 后续写入/compaction 不影响该视图
```

## 运行测试与基准

```bash
python3 -m unittest discover -s tests     # 14 个单元/并发测试
python3 bench/run_all.py                  # 六项验收门槛，退出码 0 表示全部通过
```

最近一次基准结果（50,000 key × 4 版本，12 个磁盘层 + Memtable）：

| 指标 | 门槛 | 实测 |
| --- | --- | --- |
| 点查 p99 | <= 80 ms | 约 0.11 ms |
| 旧值命中 | 0 | 0 |
| 重复结果 | 0 | 0 |
| 快照稳定率 | 100% | 100% |
| 单次点查额外内存峰值 | < 4 MiB | 约 9 KiB |
| 全量流式扫描内存峰值 | 有界 | 约 120 KiB |
| compaction 吞吐比率 | >= 0.80 | 约 1.3–1.45 |

## 已知边界

- 未实现 WAL；已刷盘的 run 与 manifest 具备崩溃原子性，但尚未刷盘的 Memtable
  在进程崩溃时会丢失。
- 单进程多线程模型：写操作与结构变更由锁串行化，读操作与后台 compaction 可并发。
- 布隆过滤器常驻内存，基准规模下约 234 KiB，属于层的长期驻留成本而非单次读开销。
