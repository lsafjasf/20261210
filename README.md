# 20261210

Repository initialized for 20261210.

## 有状态服务蓝绿在线交接

面向「实例所有权在线交接」的可运行原型与设计文档，验收目标：
零错写、零重复任务、切换 ≤ 10s、回退 ≤ 5s、旧实例保留 30 分钟、
双实例并行处理比例 ≤ 0.01%。

- 设计文档：`docs/design.md`
- 原型代码：`bluegreen/`（所有权状态机、围栏资源、实例、交接控制器、仿真）
- 单元测试：`tests/test_ownership.py`

```bash
python3 -m bluegreen.simulation
python3 -m unittest tests.test_ownership -v
```
