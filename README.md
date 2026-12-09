# WAL 乱序确定性回放

纯标准库实现（Python 3.10+）。WAL 帧可以乱序到达，恢复过程可多次从持久化
快照重启；最终状态只由 LSN 与记录内容决定，与到达顺序、重启位置和重复次数
无关。损坏帧不会被应用，扫描器会重同步到下一帧并报告精确 LSN/字节位置。

## 保证

- **确定性最终状态**：同一 LSN 同载重放幂等；同一 LSN 异载冲突按 payload
  的 SHA-256 摘要字典序选定唯一记录，因此乱序和重启不改变结果。
- **精确异常定位**：支持 `missing`、`crc_mismatch`、`truncated`、
  `conflict_duplicate`；缺帧精确到 LSN，其余异常同时给出源字节偏移。
- **截断后恢复**：不信任损坏帧声明的长度，扫描到下一个结构合法的帧头后
  继续，后续健康记录不会丢失。
- **可重启**：快照包含状态和 LSN 去重账本；重启前后重复帧仍能正确去重或
  冲突裁决。
- **内存有界**：回放流式应用，内存与当前键空间和去重账本规模相关；8 万帧
  验收峰值 RSS 约 207 MB。

## 帧格式

```
magic(4) version(1) flags(1) header_len(2) lsn(8) txid(8)
op_index(4) key_len(4) value_len(4) payload_crc32(4) key value
```

头部为 40 字节小端序，`payload_crc32` 覆盖 `key || value`。完整定义见
`walreplay/format.py`。

## 用法

```python
from walreplay import encode_record, recover_wal

frames = [encode_record(lsn, txid, op_index, key, value), ...]
blob = b"".join(frames[1:]) + frames[0]       # 乱序到达

result = recover_wal(
    blob,
    expected_lsn_range=(1, 80000),           # 用于精确发现缺帧
    restart_points=[26666, 53333],           # 两次快照恢复
    checkpoint_dir="artifacts/checkpoints",
)

print(result.state_digest)
print([anomaly.to_dict() for anomaly in result.anomalies])
```

`expected_lsns` 可替代 `expected_lsn_range`，适用于非连续 LSN 集合。未提供
期望集合时，扫描器以已观测 LSN 的内部缺口识别缺帧。

## 验证

```bash
python3 -m unittest discover -s tests -t .   # 11 个单元测试
python3 -m walreplay.benchmark               # 五组乱序 + 每组两次重启
python3 -m walreplay.benchmark --quick       # 小规模冒烟，不作为五组门禁
```

完整报告写入 `artifacts/wal_replay_report.json`，基准退出码仅在全部门禁通过
时为 0。当前结果：五组状态差异均为 0，异常定位准确率 100%，最大恢复
低于 1 秒，乱序吞吐不低于基线，峰值 RSS 约 207 MB。
