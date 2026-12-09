# 主库接管仿真（sim/）

离散事件仿真，用虚拟时钟驱动 `docs/primary-takeover-mode.md` 第 4 章的接管状态机，
在持续写入与长连接负载下自动验证全部 SLO。仅依赖 Python 3.10+ 标准库。

## 运行

```bash
python -m sim                  # 计划性接管基线
python -m sim --faults         # 注入 2% 单次建连故障
python -m sim --seed 42        # 固定随机种子复现
python -m unittest discover    # 单元 + SLO 测试
```

## 模块

| 文件 | 职责 |
| --- | --- |
| `clock.py` | 虚拟时钟、最小堆事件循环 |
| `ledger.py` | 提交账本四态机、2 s 有界队列 |
| `instance.py` | 数据库实例：epoch 门禁、fence/提升、幂等去重 |
| `coordinator.py` | 接管模式状态机与分阶段时序预算 |
| `proxy.py` | 路由翻转、冻结排队、幂等重放、建连重试、长连接迁移 |
| `engine.py` | 负载生成、组件接线、SLO 度量与断言 |

## SLO 断言

`SloReport.assert_slos()` 对六项硬指标逐条断言；任一不满足即抛出 `AssertionError`，
对应设计文档第 1.1 节的 S1–S6。
