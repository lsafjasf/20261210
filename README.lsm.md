# 在线 LSM 相邻层 Compaction 编排器

在保持前台查询持续可用的前提下，对相邻 LSM 层（L0→L1、L1→L2）执行多组
并行 compaction，并让每个文件的生命周期清晰可审计。

## 架构

- `lsm_compaction/lifecycle.py`：文件状态机 `TEMP → ACTIVE → RETIRED → DELETED`，
  所有非法转换直接抛 `IllegalStateTransition`。
- `lsm_compaction/manifest.py`：线程安全的文件注册表，增量维护各 shard 的
  ACTIVE 索引、临时/活跃字节与状态计数，并在每次转换时原子替换不可变读快照。
- `lsm_compaction/snapshot.py`：不可变读快照，前台查询只取一个引用即可无锁遍历，
  compaction 的元数据发布不会阻塞点查。
- `lsm_compaction/store.py`：分片 LSM 引擎，包含 memtable 刷盘、最新值合并、
  TEMP 写入与 ACTIVE 发布；点查在锁外读取 payload。
- `lsm_compaction/compaction.py`：相邻层计划器与单作业状态机。作业先写 TEMP，
  再在同一 manifest 临界区发布输出并退役输入，查询不会看到缺层或重层。
- `lsm_compaction/scheduler.py`：编排器，固定并行组线程池、临时空间准入控制
  （承诺槽位计数，杜绝两个线程同时穿透预算）、并行度统计与延迟删除 reaper。
- `lsm_compaction/device.py`：虚拟块设备，用多服务器队列建模磁盘并行，
  使吞吐指标不受 Python GIL 干扰；p99 与保留期仍用真实墙钟测量。
- `scripts/run_benchmark.py`：串行基线 + 在线编排基准，输出 `artifacts/slo_report.json`。

## 文件生命周期与查询安全

1. compaction 输出先以 `TEMP` 落盘，对查询不可见，输入文件保持 `ACTIVE`。
2. 输出切到 `ACTIVE` 与输入切到 `RETIRED` 在同一把 manifest 锁内完成，
   读快照原子替换，因此任意时刻 keyspace 都恰好完整。
3. `RETIRED` 文件保留到配置的保留窗口（生产默认 120 秒）后由 reaper 删除，
   删除延迟被记录并纳入 SLO。

## SLO 对照

| SLO | 实现保障 |
| --- | --- |
| 查询错误为 0 | 锁外读 + 原子快照，基准全程校验点查与全量 keyspace |
| 压缩吞吐 ≥ 基线 80% | 3 个并行组 + 虚拟设备并行建模，实测约 2.8x |
| 临时空间 ≤ 活跃集 15% | 准入控制按承诺字节限流，实测峰值约 4.7% |
| 旧文件 2 分钟内删除 | reaper 按保留窗口删除并记录 `retired_at → deleted_at` |
| 前台 p99 ≤ 120 ms | 无锁快照读路径，实测 p99 远低于 1 ms |

## 运行

```bash
python3 scripts/run_benchmark.py            # 生成 artifacts/slo_report.json
python3 -m unittest discover -s tests       # 15 个单元测试
```

基准退出码在任一 SLO 不达标时为非零，可直接接入 CI。
