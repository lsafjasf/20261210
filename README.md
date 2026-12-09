# 20261210

Repository initialized for 20261210.

## WAL 提交边界判定恢复

`walstore/` 实现了带提交边界判定（commit-boundary determination）的
WAL 与 KV 存储，`benchmark.py` 验证恢复正确性与性能预算。

### 提交边界判定模式

- `atomic_frame`（默认）：一个事务序列化为单帧
  `[magic|len|txid|op_count] [ops...] [crc32]`。帧完整且 CRC 校验
  通过才算已提交。
- `record_stream`：事务为 BEGIN / OP* / COMMIT 记录序列，COMMIT
  记录携带事务内校验和；只有遇到完整 COMMIT 才认定为已提交。

### 恢复语义

恢复顺序扫描日志，遇到第一条不完整或校验失败的记录即停止：
尾部缺失但前缀完整时，只恢复到最后一个确定事务（committed
prefix），撕裂尾部（torn tail）一律排除。修复仅将文件截断到
`valid_end`，空间回收可延后（`--defer-truncation`），绝不重写
全部历史。

### 约束映射

| 约束 | 实现与验证 |
| --- | --- |
| 错误提交为零 | 仅应用 CRC 有效的已提交前缀；`zero_erroneous_commits` 检查 txid 序列 |
| 恢复 ≤ 10 s | 单次顺序扫描 + 流式应用（O(状态) 内存）；`recovery_within_10_seconds` |
| 恢复后首读 p99 ≤ 100 ms | 恢复后状态常驻内存，读为字典查询；`first_read_within_100_ms` / `read_p99_within_100_ms` |
| 正常吞吐可降 10% | 与同数据流的无提交边界基线对比（中位数，5 次探针）；`throughput_loss_within_10_percent` |
| 空间回收可延后 | `recover(truncate=False)` / `--defer-truncation` |
| 不重写全部历史 | 仅截断尾部 `repaired_bytes`；`no_history_rewrite` |

### 运行

```sh
python3 -m unittest discover -s tests        # 单元测试
python3 benchmark.py                          # 默认 100k 事务基准
python3 benchmark.py --mode record_stream     # 记录流模式
python3 benchmark.py --defer-truncation       # 延后空间回收
```

基准报告写入 `artifacts/wal_benchmark*.json`，全部 `checks` 为真时
退出码为 0。
