# 路由实例代际迁移

支持路由实例更换时的**代际预演、渐进放量与快速回退**，并内建迁移 SLA 度量：
错误路由为零、收敛不超过 5 秒、重复任务为零，请求可短暂排队且正常 p99 保持在 200 ms 内。

## 快速开始

零第三方依赖，Python 3.10+ 即可运行：

```bash
python3 demo.py
python3 -m unittest discover -s tests -v
```

## 最小用法

```python
from router_migration import (
    DualGenerationRouter, Instance, MigrationConfig, RouteRequest,
)

router = DualGenerationRouter(
    old=Instance("v1", generation=1, handler=lambda payload: ("v1", payload)),
    new=Instance("v2", generation=2, handler=lambda payload: ("v2", payload)),
    config=MigrationConfig(),
)

router.begin_shadow()          # 代际预演：新代际只收影子流量
router.begin_ramp(1)           # 1% 真实流量切入新代际
router.set_ramp(50)            # 推进到 50%
table, converged = router.promote_and_drain()  # 原子切流并等待 ≤5s 收敛
router.rollback()              # 任意阶段一键回退旧代际

report = router.metrics.snapshot()
assert report.healthy          # 零错误/零错误路由/零重复/p99 与收敛达标
```

重复任务通过 `RouteRequest(..., dedupe_key="job-42")` 去重：同 key 并发只执行一次，
失败不写缓存、可安全重试。

## 目录

| 路径 | 说明 |
| --- | --- |
| `router_migration/types.py` | 领域类型与迁移配置 |
| `router_migration/policy.py` | 确定性哈希选路与放量/回退策略 |
| `router_migration/router.py` | 双代际状态机、有界排队、去重与排空 |
| `router_migration/metrics.py` | 线程安全度量与 SLA 报告 |
| `tests/` | 24 个 `unittest` 用例，含并发压测 |
| `demo.py` | 端到端迁移演示 |
| `DESIGN.md` | 详细设计、SLA 映射与操作手册 |
