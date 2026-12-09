# 20261210

Repository initialized for 20261210.

## 搬迁期快照漫游模式（Snapshot Roaming）

`roam/` 提供文件搬迁期的版本化快照漫游能力：每次读取都钉住一个不可变
代际视图，后台迁移完成整代替换后一次性原子切换，读取方无感知。

### 核心语义

- **版本视图钉住**：`store.snapshot()` 返回钉住当前代际的句柄，句柄
  生命周期内所有读取都落在同一版本视图；`store.read(path)` 始终读
  最新代际。
- **后台代际替换**：`Migrator` 在 staging 区构建下一代（并行
  `copy_file_range` 内核拷贝，或安全时硬链接复用），逐文件 sha256
  校验并写 ledger/manifest，随后原子 rename + 指针交换完成切换。
- **零遗漏零重复**：目标代际密封前对源/目标路径集合做 omit/dup/extra
  对账，全部为零才提交。
- **快照创建不阻塞**：迁移传输路径不持有任何存储锁，快照创建是 O(1)
  指针读取 + 引用计数。
- **旧代际回收**：引用计数归零且已被取代的代际自动销毁；被长寿命
  快照钉住的代际保留，支持多代漫游链。

### 快速开始

```python
from roam import VersionedStore, Migrator

store = VersionedStore("fs", root="/data/store", initial={"a.bin": b"..."})
pinned = store.snapshot()          # 钉住 gen-0000
report = Migrator(store, mode="auto", workers=16).migrate()
assert report.ok and report.exact  # omit/dup/mismatch 全零
pinned.read("a.bin")               # 仍是 gen-0000 视图
store.read("a.bin")                # 已是 gen-0001 视图
pinned.close()
```

内存后端用 `VersionedStore("memory", initial=...)`；`mode="copy"` 强制
真实拷贝，`mode="auto"/"hardlink"` 优先硬链接复用；`deep_verify=True`
开启目标端重读逐字节校验（默认快速路校验源哈希 + 尺寸/inode，清单中
记录 sha256 供后续擦洗校验）。

### 门禁基准

```bash
python3 benchmarks/run_gates.py
```

复现 8 项验收门禁并写入 `artifacts/benchmark-summary.json`：
零遗漏/重复 + 钉住快照风暴、读取 p99 ≤ 100ms、15 秒内代际切换、
多代漫游链、文件系统树精确搬迁、临时空间 ≤ 15%、搬迁吞吐 ≥ 基线
60%、新快照创建不被迁移阻塞。
