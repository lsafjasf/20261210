# archnav

只追加归档读取库，支持在**尾部索引缺失、截断或损坏**时切换到
**目录局部导航模式**，仅靠每个条目帧自带的 magic、头部 CRC 与负载 CRC
重建一份可验证的健康条目视图，并对损坏区域做字节级精确定位。

## 特性

- 双模式导航：尾部索引快速路径（`tail`）+ 局部导航恢复（`local`），自动回退。
- 每个健康条目独立校验，读取时再次复核，保证可验证性。
- 损坏帧/帧间垃圾通过流式 magic 再同步跳过，错误携带精确字节区间与阶段。
- 临时空间硬预算（默认归档大小的 10%），超限即中止并清理，不静默占盘。
- 零第三方依赖，仅使用 Python 标准库。

## 快速上手

```python
from archnav import ArchiveWriter, ArchiveReader

with ArchiveWriter("demo.bin") as w:
    w.append("a", b"hello")
    w.append("b", b"world")
    w.finalize()

with ArchiveReader("demo.bin") as r:
    report = r.build_view()              # tail 不可用时自动回退 local
    print(report.mode, report.healthy_count, report.errors)
    for view in report.healthy_entries:
        name, data = r.read_entry(view)  # 再次 CRC 复核
```

强制局部导航（忽略尾部索引）：

```python
report = r.build_view(force_local=True)
```

恢复并重建索引侧车（受 10% 临时空间预算保护）：

```python
sidecar = r.rebuild_tail_index(report, "demo.tail.idx")
```

## 测试

```bash
python3 -m unittest discover -s tests -v
```

## 文档

- `docs/ARCHIVE_FORMAT.md`：帧格式、尾部索引与局部导航算法。
- `docs/RECOVERY_SLO.md`：恢复 SLO 与测试的逐条映射。

## 目录

```
archnav/          库代码（format/budget/writer/reader/cli）
tests/            30 项单元与端到端测试
docs/             格式与 SLO 文档
```
