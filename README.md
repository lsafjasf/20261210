# 批量提交日志：崩溃一致性模式

纯 Python 标准库实现的批量 WAL（Write-Ahead Log）。每次 `commit_batch`
返回的 `CommitAck` 都对应一个已经 `write + fsync` 的完整可重放帧边界；
随机断电、撕裂尾、慢盘延迟和多线程并发交错下，已确认记录不丢失，恢复后的
LSN 流不出现重复。

## 一致性契约

- **确认不提前**：严格模式下，帧完整写入并对数据文件执行 `fsync` 后才返回
  ACK；段轮换创建的新段还会 fsync 段头并 fsync 父目录。
- **确认即可重放**：ACK 携带 `batch_id`、`base_lsn`、`last_lsn`、
  `segment_id`、`offset` 和 `frame_size`；恢复器可从该边界重新扫描。
- **LSN 唯一且连续**：所有 LSN 在单写锁内分配，一个批量帧包含连续 LSN；
  恢复时按 LSN 建账。相同 LSN 且载荷/批次一致的重复帧只保留一份；相同
  LSN 但载荷冲突会报告 `conflicting_lsn` 并拒绝打开日志。
- **撕裂尾安全**：固定头、声明长度和 CRC32 校验共同识别截断头、截断帧和
  CRC 错误；恢复只应用最后一个完整 CRC 有效前缀，可选地把撕裂尾截断到
  `valid_end`，绝不重写历史。
- **并发交错安全**：`BatchCommitLog` 用可重入锁串行化 LSN 分配、帧追加、
  轮换和 fsync；同一进程的多生产者不会交错帧字节。真实目录还使用
  `wal.lock` 的 `flock` 阻止多进程同时写同一目录。
- **组提交**：`GroupCommitLog` 用后台 flusher 合并并发批次，整组写入并
  fsync 后才统一完成调用；`flush_interval_ms` 可延长刷盘等待以提高吞吐，
  但任何调用都不会在组持久化屏障前得到确认。

## 帧格式

```text
magic(4) = b"BCWL"
version(1) = 1
frame_type(1): 1=segment header, 2=batch
flags(2)
batch_id(8, LE)
base_lsn(8, LE)
record_count(4, LE)
payload_len(4, LE)
payload
crc32(4, LE) over header + payload
```

固定头为 32 字节，CRC 为 4 字节。批量 payload 自身是
`record_count(u32)` 后接若干 `record_len(u32) + record_bytes`。段文件命名为
`seg-000000000001.wal`、`seg-000000000002.wal`，恢复时按段号排序。

## 快速使用

```python
from batchwal import BatchCommitLog, recover_directory

with BatchCommitLog("./data/wal", segment_max_bytes=16 * 1024 * 1024) as log:
    ack = log.commit_batch([
        b"order-1001: created",
        b"order-1002: paid",
    ])
    print(ack.to_dict())

report = recover_directory("./data/wal")
assert report.ok and report.lsn_sequence_ok
for record in report.records:
    print(record.lsn, record.payload)
```

高并发组提交：

```python
from batchwal import GroupCommitLog

with GroupCommitLog("./data/group-wal", flush_interval_ms=2.0) as log:
    ack = log.commit_batch([b"batch-record"])
```

故障实验台可直接用于自定义种子矩阵：

```python
from batchwal.crashlab import run_crash_seed

result = run_crash_seed(20261210, rounds=3, producers=6,
                       commits_per_producer=8, batch_size=2)
assert result.passed
```

## 验证与验收

运行全部单元/集成测试：

```bash
TMPDIR="$PWD/.tmp/tmp" python3 -m unittest discover -s tests -t . -v
```

运行完整验收（单测 + 64 个确定性故障种子 + 3 个真实 `SIGKILL` 子进程矩阵
+ 100,000 条记录恢复计时 + 性能探针）：

```bash
TMPDIR="$PWD/.tmp/tmp" python3 scripts/acceptance.py \
  --output artifacts/crash-consistency-report.json
```

小规模冒烟：

```bash
TMPDIR="$PWD/.tmp/tmp" python3 scripts/acceptance.py --quick-benchmark \
  --seeds 4 --fault-rounds 1 --kill-cases 1 --recovery-records 1000
```

单独运行性能探针：

```bash
python3 benchmark.py --output artifacts/wal_performance.json
python3 benchmark.py --quick --output artifacts/wal_performance_quick.json
```

最新完整验收证据位于 `artifacts/crash-consistency-report.json`，测试日志位于
`artifacts/unittest-all.log` 和 `artifacts/unittest-acceptance.log`。报告中的
关键门禁包括：

- `fault_matrix_summary.passed_seeds == seed_count`，且
  `total_acknowledged_records` 中每条 ACK 记录都能按原 LSN/载荷恢复。
- `subprocess_kill_matrix.passed == true`：真实多生产者 worker 被
  `SIGKILL` 后，独立 ack 日志中的全部确认记录恢复且载荷一致。
- `recovery_scale.checks.recovery_within_10_seconds`：100,000 条记录的
  顺序扫描、CRC、LSN 对账和摘要远低于 10 秒预算。
- `performance.framing_overhead.throughput_ratio >= 0.80`：CRC/帧边界
  相对最小 legacy 长度帧的配对中位数吞吐比例。

## 故障模型

`batchwal.storage.FaultyDisk` 提供两种状态：`volatile_files` 表示写后可见但
未 fsync 的易失缓存，`durable_files` 表示最后一次文件 fsync 后的持久镜像；
目录项另有 `durable_entries`，只有 `fsync_directory()` 才提交。
`power_loss()` 会把易失状态回滚到最后持久屏障。`FaultConfig` 还可注入慢写、
慢 fsync、部分写、fsync 前后断电和目录 fsync 后断电。

`crashlab.run_crash_seed()` 在同一故障盘上执行多轮并发生产者、随机延迟断电、
恢复、重开和续写，并用 `AckLedger` 对账。`run_subprocess_kill_matrix()`
则启动 `batchwal.crash_worker` 子进程，在真实 ext4 目录中并发提交，到点
`kill -9`，再由父进程恢复。

## 性能与刷盘策略

- 默认 `BatchCommitLog` 采用“每批一个完整帧 + 一次 fsync”的最严格屏障，
  确认延迟包含一次磁盘 fsync；适合正确性优先的小规模或大批量提交。
- `GroupCommitLog(flush_interval_ms=...)` 适合高并发批量提交：多个批次合并
  到一次追加和 fsync，组内所有调用在同一持久屏障后确认。延长间隔只增加等待
  时间和合并机会，不改变确认边界。
- 段大小、批大小和并发度可按磁盘调整；恢复是顺序流式扫描，内存只保存恢复出
  的 LSN/载荷索引与报告，不依赖全量重写历史。
- 性能探针把“帧格式/CRC 开销”和“真实 fsync 持久化成本”分开测量：前者与
  legacy 裸帧在均不 fsync 的条件下配对比较，用于验证 80% 吞吐下限；后者
  由 `durable_group_commit` 报告真实并发组提交吞吐、组大小和恢复时间。

## 模块布局

- `batchwal/frame.py`：帧编码、CRC、批量载荷编解码。
- `batchwal/storage.py`：`OsStorage` 真实文件后端与 `FaultyStorage` 故障盘。
- `batchwal/recovery.py`：段扫描、撕裂尾修复、LSN 去重/冲突检测和报告。
- `batchwal/log.py`：严格同步 `BatchCommitLog` 与 `CommitAck`。
- `batchwal/group.py`：并发组提交 `GroupCommitLog`。
- `batchwal/crashlab.py`：确定性故障矩阵和子进程 kill 矩阵。
- `batchwal/crash_worker.py`：真实 kill 矩阵使用的并发 worker。
- `tests/`：帧、恢复、并发、组提交和崩溃实验台测试。
- `scripts/acceptance.py`：一键验收与 JSON 证据生成。
