# 20261210

Repository initialized for 20261210.

## 协作式消费者组分区并发搬迁

标准库实现的消费者组参考实现，演示成员加入/退出时分区的协作式增量搬迁，
并把零遗漏、重复率、恢复时间、吞吐与停顿等 SLO 变成可测量断言。

### 目录

- `coopcg/`：broker、组协调器、粘性分配器、消费者与可观察性指标。
- `tests/`：分配器、迁移差集、epoch fencing 与崩溃恢复单元测试。
- `scripts/validate_slo.py`：注入加入/优雅退出/硬崩溃/冻结事件并验证全部 SLO。
- `docs/DESIGN.md`：需求到机制与度量的完整设计说明。
- `artifacts/slo_report.json`：运行验证后生成的结构化报告。

### 运行

```bash
python3 -m unittest discover -s tests -v
python3 scripts/validate_slo.py
```

仅依赖 Python 3 标准库，无需第三方包。
