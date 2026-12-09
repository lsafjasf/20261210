# 恢复能力与 SLO 验收映射

本文档把需求中的每条指标映射到实现位置与可执行测试。运行：

```bash
python3 -m unittest discover -s tests -v
```

## 指标对照

| 需求指标 | 实现保证 | 验证测试 |
| --- | --- | --- |
| 尾部索引不完整时仍建立可验证的健康条目视图 | tail 校验失败自动回退 local，逐帧 magic/头部 CRC/负载 CRC 校验 | `tests/test_recovery.py` 中截断、撕裂页脚、索引 CRC 用例 |
| 健康条目读取成功率 100% | 每个健康条目独立校验后才入视图，读取时再次复核 | `test_healthy_read_success_rate_is_100_percent`、`test_all_healthy_entries_remain_independently_verifiable` |
| 错误定位准确率 100% | `ErrorRecord` 给出精确字节区间与阶段 | `tests/test_localization.py` 全量注入缺陷逐一定位断言 |
| 恢复不超过 5 分钟 | 单次顺序流式扫描，无重复全量遍历 | `test_recovery_time_within_five_minutes`（断言 < 300s） |
| 恢复吞吐可降至基线 50% | local 与 tail 读取并校验相同字节，仅少一次索引解析 | `test_local_throughput_at_least_half_of_baseline`（断言比率 ≥ 0.5） |
| 临时空间不超过归档大小 10% | `TempBudget` 硬上限，写入前预留，超限即中止并清理 | `tests/test_budget.py` 全部用例 |

## 关键设计取舍

- **校验优先于索引**：tail 模式也对每个条目重新做 CRC，而不是盲信索引，
  因此索引与帧数据不一致时仍能发现缺陷。
- **流式再同步**：损坏间隙通过固定大小分块 + 3 字节滑动窗口扫描 magic，
  峰值内存与间隙长度无关，避免为恢复而分配整档内存。
- **位移容忍**：local 模式放宽内嵌偏移的严格相等，使帧间插入/丢失字节后
  仍可恢复后续健康条目；CRC 仍然保证内容可信。
- **预算即护栏**：临时空间不是"事后统计"，而是每次预留的硬约束，从机制上
  杜绝侧车文件突破 10% 上限。

## CLI 快速验证

```bash
python3 -m archnav.cli create demo.bin name=payload.txt
python3 -m archnav.cli list demo.bin            # tail 模式
python3 -m archnav.cli list demo.bin --local    # 强制局部导航
python3 -m archnav.cli verify demo.bin --local
python3 -m archnav.cli rebuild demo.bin         # 恢复并重建索引侧车
```
