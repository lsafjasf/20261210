# 20261210

Repository initialized for 20261210.

## 跨集群事务接管：确定性定局模式

协调者故障后，新领导者基于已持久化投票执行确定性规则
（全员 yes 才 COMMIT，否则 ABORT），裁决先落盘后幂等下发，
配合 epoch 围栏与效果去重，保证唯一结论、零部分提交、零重复执行。

### 运行

```bash
python3 benchmark.py            # 故障注入基准，写 artifacts/benchmark-report.json
python3 -m unittest discover -s tests -v   # 安全不变量测试
```

### SLO 与实测

| 指标 | 预算 | 实测（基准） |
| --- | --- | --- |
| 端到端恢复 | ≤ 30 s | ≈ 0.1 s |
| 新事务准入延后 | ≤ 10 s | ≈ 0.1 s |
| 已定局查询 p99 | ≤ 500 ms | ≈ 0.0005 ms |

### 结构

- `xctakeover/`：协议实现（存储原语、参与者、协调者、不变量校验）
- `benchmark.py`：128 prepared / 64 committed 场景与门限判定
- `tests/test_invariants.py`：abort 路径、围栏、重复接管、准入等测试
- `docs/design.md`：协议设计、确定性证明与故障矩阵
