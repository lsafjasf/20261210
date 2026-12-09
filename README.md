# 数据库切换模式：连接、事务租约与未完成请求协同迁移

零外部依赖、纯标准库的数据库在线切换内核 + 可执行 SLO 验证套件。切换不是改一个连接串，而是让**连接池、事务租约、在途/排队请求**在同一个状态机里同时迁移、逐步收敛：旧连接先排空再退役，新连接提前预热承接流量，尚未开始事务的请求在有界队列中于原子切换点重绑到新库；任一门禁失败都回滚旧库并恢复服务。

## SLO 预算与实测

预算定义在 `dbswitch/types.py` 的冻结数据类 `SwitchLimits`（构造校验、运行期不可改）。实测来自 `python3 -m dbswitch.simulation` 的真实线程负载（Python 3.14），数字每次运行实时计算：

| 要求 | 硬预算 | 600 请求实测（多轮稳定） |
| --- | --- | --- |
| 失败请求低于 0.1% | `max_failure_ratio=0.001` | `0/600 = 0`；2000 请求同样 0 失败 |
| 双写冲突为零 | 跨代际幂等围栏 + epoch 写门禁 | `dual_write_conflicts=0`；跨库重试返回首张回执 |
| 5 秒内恢复 | `max_switch_seconds=5.0`；旧租约排空 `drain_timeout=0.8` | 正式切换约 `0.08s`；目标不健康回滚约 `0.00s` |
| 新请求最多排队 1 秒 | `max_queue_seconds=1.0`（超时计失败） | 最大真实排队约 `0.08s` |
| 吞吐可短降 20% | 切换邻域滑动窗口比值 `>= 0.80` | 最差比值约 `0.86`（约 14% 短时回落） |
| 确认释放前旧租约不得复用 | `RELEASE_PENDING` 隔离 + 迁移栅栏 | 单测与端到端测试覆盖 |

负载场景中约 24 个切换瞬间在队请求被迁移重绑，约 300 个已确认旧租约归档到新代际审计域，32 条旧连接全部退役、32 条新连接就绪。

## 快速开始

```bash
# 三个并发场景 + 全部 SLO 断言；任一断言失败退出码为 1
python3 -m dbswitch.simulation
python3 -m dbswitch.simulation --requests 2000

# 14 个单元/SLO 测试（约 3 秒）
python3 -m unittest discover -s tests -v
```

## 代码地图

- `dbswitch/types.py`：冻结 SLO 预算、状态枚举、`Receipt`/`SwitchReport` 契约、错误类型。
- `dbswitch/connections.py`：代际连接池与 `READY/IN_USE/DRAINING/RELEASE_PENDING/CLOSED` 状态、排空/回滚/确认释放/退役。
- `dbswitch/leases.py`：事务租约生命周期；未确认释放隔离、确认后迁移后继租约、旧租约归档。
- `dbswitch/database.py`：epoch 写门禁内存库 + 跨代际 `CommitFence`（request_id 幂等账本）。
- `dbswitch/controller.py`：`DatabaseSwitcher` 状态机、有界请求队列、排空等待、原子提交点、回滚与报告。
- `dbswitch/simulation.py`：真实线程负载、吞吐窗口度量、三类场景与 CLI 断言。
- `tests/`：`test_leases.py`、`test_switch.py`（8 个端到端场景）、`test_slo.py`。
- `docs/design.md`：不变量论证、切换时间线、故障注入与生产映射。

## 最小用法

```python
from dbswitch import Database, DatabaseSwitcher

old = Database("old", generation=1, epoch=1)
new = Database("new", generation=2, epoch=0, writable=False)
switcher = DatabaseSwitcher(old=old, new=new, old_capacity=32, new_capacity=32)

switcher.request("order-1", "payload")      # 切换前走旧库
report = switcher.switch()                  # 排空租约 -> 栅栏旧库 -> 激活新 epoch -> 重绑排队请求 -> 退役旧连接
assert report.switched and report.elapsed_seconds < 5.0
switcher.request("order-2", "payload")      # 切换后走新库
```

目标不健康时 `switch()` 返回 `switched=False, recovered=True`，旧库继续服务，修复后可再次 `switch()` 重试。事务结果不确定时调用 `switcher.confirm_release(lease_id)`；确认前该租约与连接保持隔离，切换会因排空超时自动回滚。

## 安全不变量

- 同一 `request_id` 在两个代际上最多产生一张回执、一次真实变更（共享幂等围栏）。
- 旧库栅栏后任何写入被拒；新库 epoch 必须前进，携带旧 epoch 的陈旧写入抛 `StaleGenerationError`。
- 连接只从 `READY` 分配；`RELEASE_PENDING` 连接不会被复用；租约迁移要求旧租约已 `RELEASED`，`MIGRATED` 租约只读。
- 队列等待、排空、切换总时长分别受 1s / 0.8s / 5s 硬预算约束，预算对象冻结不可运行期放宽。
