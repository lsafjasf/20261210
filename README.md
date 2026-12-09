# 20261210

Repository initialized for 20261210.

## genclean：文件代际清理

带清单交接、原子切换、预算化清理与可验证回退的两代文件管理库与 CLI，
设计细节见 [DESIGN.md](DESIGN.md)。

### 快速上手

```bash
# 目录结构：<root>/generations/<id>/...
python3 -m genclean.cli --root <root> init old
python3 -m genclean.cli --root <root> handoff old new run-001
python3 -m genclean.cli --root <root> cleanup --max-seconds 300 --max-entries 10000
python3 -m genclean.cli --root <root> rollback --reason manual
python3 -m genclean.cli --root <root> recover --break-stale-lock
python3 -m genclean.cli --root <root> status
python3 -m genclean.cli --root <root> query path/to/file
```

### 测试

```bash
python3 -m unittest discover -t . -s tests -v
```

### 模块

- `genclean.manager.CleanupManager`：交接、清理、回退、恢复状态机
- `genclean.manifest.HandoffManifest`：带 SHA-256 摘要的交接清单
- `genclean.state.StateStore` / `CleanupLock`：原子状态与 flock 互斥
- `genclean.layout.Layout`：`current` 原子指针与只读查询路径
- `genclean.events.EventLog`：fsync 落盘的 JSONL 审计事件
