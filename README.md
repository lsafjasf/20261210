# wal-rotation：在线 WAL 段滚动

纯 Python 标准库实现的预写日志段换代组件。它把记录写入带 CRC 和单调 LSN
的段文件；轮换时先在写锁外准备下一代段，再用一次短临界区切换活跃段，
随后密封旧段并发布原子边界标记。连续 1000 次轮换期间，多写线程和多个尾部
读者并发运行，记录顺序、LSN 链和跨段字节流均可逐字段校验。

## 需求映射

| 要求 | 实现与验证 | 本机结果 |
| --- | --- | --- |
| 连续 1000 次在线轮换 | `acceptance.py` 固定执行 1000 次 `rotate()` | `rotation_count_exact=true` |
| 读写尾部跨段连续 | `TailFollower` 跨 `.wal.seal` 边界读取；3 个读者与恢复流比较 LSN、段号、载荷键和 SHA-256 | 全部匹配，0 中断 |
| 已提交可见性错误为零 | 每帧 magic/长度/CRC；LSN 全局连续；`append(fsync=True)` 成功后才推进提交水位；恢复只接受完整校验前缀 | 错误数 `0` |
| 恢复不超过 5 秒 | 按段 ID 顺序扫描，截断撕裂尾部；报告计时包含重新打开和 flock | 完整报告最大 `0.009058s` |
| CPU 峰值不超过 2 核 | `/proc/<pid>/stat` 20ms 采样整个进程的聚合 CPU | 峰值 `0.9906` 核 |
| 轮换吞吐可降至基线 65% | 同帧格式、同负载的单段基线 vs 1000 次滚动，3 次探针取中位数 | 比率 `0.8171`，门禁 `>=0.65` |
| 不停写、不乱序 | 轮换准备不持有 append 锁；切换仅交换指针；写线程错误为零，每写者序号保持递增 | 最大 append 延迟 `16.90ms` |

完整机器可读报告：`artifacts/wal-rotation-acceptance.json`；快速报告：
`artifacts/wal-rotation-acceptance-quick.json`；测试日志：
`artifacts/unittest-wal-final.log`。

## 运行验证

```sh
python3 -m unittest discover -s tests -v
python3 acceptance.py                 # 完整 SLO 门禁，写入 artifacts/
python3 acceptance.py --quick          # 仍执行 1000 次轮换，缩小并发负载
python3 acceptance.py --skip-crash     # 跳过真实 SIGKILL 矩阵
```

测试和验收默认把数据放在仓库内的 `.tmp/`，不依赖已满的 `/tmp`。
`.tmp/`、`__pycache__/` 已由 `.gitignore` 忽略。

## 快速使用

```python
from wal_rotation import WalRoller, TailFollower, recover_root

with WalRoller("./data/wal", fsync=True) as wal:
    first = wal.append(b"record-1")   # LSN=1, segment_id=1
    wal.append(b"record-2")
    wal.rotate(reason="size-or-manual")
    wal.append(b"record-3")           # LSN=3, segment_id=2

report = recover_root("./data/wal")
assert report.lsn_sequence_ok()
assert [record.payload for record in report.records] == [
    b"record-1", b"record-2", b"record-3",
]

with TailFollower("./data/wal", poll_interval=0.001) follower:
    record = follower.next_record(timeout=1.0)
    print(record.lsn, record.segment_id, record.payload)
```

`WalRoller` 还支持 `segment_max_bytes` 与 `auto_rotate=True`：后台守护线程在
段大小超过阈值后执行同一套在线轮换协议。同一目录使用 `wal.lock` 的 `flock`
保证同一时刻只有一个写进程。

## 磁盘布局

```text
<root>/
  wal.lock                         # 进程级排他锁
  seg-000000000001.wal             # 段头 + 若干 CRC 记录帧
  seg-000000000001.wal.seal        # 旧段密封边界标记（供尾部读者跨段）
  seg-000000000002.wal
  seg-000000000002.wal.seal
```

记录帧格式为：

```text
[magic WLR1:4][lsn:u64 LE][segment_id:u64 LE][payload_len:u32 LE]
[payload][crc32(header + payload):u32 LE]
```

段文件头包含 `WALR`、版本、段 ID 和创建时间，尾部带 CRC32。段 ID 单调递增；
恢复时按文件名排序，逐段扫描并要求所有记录 LSN 从 1 开始连续。

## 模块

- `wal_rotation/frame.py`：帧/段头编解码、CRC、流式段扫描与停止原因。
- `wal_rotation/segment.py`：段文件句柄、目录 fsync、flock、密封标记。
- `wal_rotation/wal.py`：`WalRoller` 写路径、两阶段轮换、关闭与统计。
- `wal_rotation/tail.py`：可跨段跟随的 `TailFollower`。
- `wal_rotation/recovery.py`：多段顺序恢复、LSN 链校验和撕裂尾部截断。
- `wal_rotation/scenarios.py`：1000 轮换并发风暴与吞吐对比。
- `wal_rotation/crash.py` / `crash_worker.py`：真实子进程 `SIGKILL` 矩阵。
- `acceptance.py`：一键 SLO 验收和 JSON 报告。
- `tests/test_wal_rotation.py`：9 个单元/集成/故障注入测试。

详细协议和故障矩阵见 [DESIGN.md](DESIGN.md)。
