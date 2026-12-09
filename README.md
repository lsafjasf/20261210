# 20261210

批次压缩的解压错误隔离能力：单个或多个压缩块损坏只隔离坏块，健康消息零丢失、
零重复副作用，并支持选择性重传与进程重启恢复。设计细节见 [DESIGN.md](DESIGN.md)。

## 快速开始

```python
from batchisolation import (
    BatchWriter, BatchProcessor, DedupeLog, SqlitePayloadSink,
)

# 发送端：分块独立压缩
writer = BatchWriter(block_size=32)
for message_id, payload in messages:
    writer.add(message_id, payload)
wire = writer.build()

# 接收端：事务型精确一次投递，损坏块自动登记选择性重传
processor = BatchProcessor(
    DedupeLog("delivery.db"), SqlitePayloadSink()
)
outcome = processor.handle_batch(wire)
if outcome.repair_requested:
    repair_wire = writer.retransmit(outcome.pending_repair)
    processor.handle_repair(repair_wire)
```

## 验证

```bash
python3 -m unittest discover -s tests   # 33 个测试：隔离/重传/去重/重启/风暴/模糊
python3 scripts/benchmark.py            # 恢复吞吐 >= 0.80 门禁 + 压缩率报告
```
