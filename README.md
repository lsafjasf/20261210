# 可恢复安全压缩（Crash-Safe Compaction）

面向 LSM/版本化存储的全量压缩任务：输出分片、删除标记和新版本在提交前全部不可见，
只有一次原子 `manifest` 替换构成读取端可见边界。进程可在任意持久化栅栏被硬终止，
重启后从上一分片检查点继续。

## 保证

- **唯一可见边界**：读者只读取 `manifest.json`。`staging/` 半成品和已改名但未提交的
  `versions/` 目录都不会进入快照。
- **删除不复活**：压缩覆盖 manifest 中的全部活分段；最新记录为删除时默认不输出旧值，
  提交后旧分段不再被引用。并发写入作为 manifest 尾部保留，不会覆盖。
- **输出不重复**：归并按 key 分组，只产出一条最新记录；每个分片完成并 `fsync` 后才
  推进游标，崩溃后最多重做一个分片。未被检查点引用的分片在恢复时删除。
- **确定性恢复**：任务按 `merging → sealed → committing → committed` 推进。
  `committing` 预写目标代际，manifest 已切换但进程未记账时也能识别提交完成。
- **资源上限**：默认内存预算 512 MiB；归并只保留各输入游标和一个 key 组。默认
  worker 数不超过 CPU 的 50%，常驻内存超过软阈值后自动再降为 50%。

## 快速开始

```python
from compaction import CompactionConfig, Compactor, Store

store = Store("data", create=True)
store.put("user:1", "alice")
store.delete("user:2")
result = Compactor(store, CompactionConfig()).compact()

print(result.records_out, result.tombstones_dropped)
print(store.snapshot().get("user:1"))
```

命令行：

```bash
python3 -m compaction init data
python3 -m compaction put data user:1 alice
python3 -m compaction delete data user:2
python3 -m compaction compact data --part-bytes 8388608
python3 -m compaction validate data
python3 -m compaction dump data
```

`compact` 输出 JSON 结果，包含 `generation`、`parts`、`records_out`、
`tombstones_dropped`、`effective_workers` 和 `peak_rss_bytes`。

## 验证

```bash
python3 -m unittest discover -s tests -v
python3 scripts/benchmark.py
```

测试覆盖 manifest 唯一可见性、删除收敛、分片唯一 key、并发尾写、旧快照读取，
以及 11 个落盘/提交栅栏的硬终止恢复。基准连续终止 3 次，验证：

```text
changes=120000  input≈51MB  output_keys=19129
crashes=3  recovery≈2s  peak_child_rss≈60MB
zombie_deleted_keys=0  duplicate_output_keys=0
worker_limit=10 (CPU 的 50%)
```

设计细节和故障矩阵见 [DESIGN.md](DESIGN.md)。
