# 跨版本数据库安全换库

这是一个无外部依赖的迁移编排核心，覆盖兼容预检、影子读流量、异步双写、验证门禁和 10 秒内切换。所有硬性预算都在运行时和测试中强制执行，而不是仅写在文档里。

## 快速开始

```bash
PYTHONPATH=src python3 -m crossdb_migrate preflight \
  --manifest examples/migration.json
PYTHONPATH=src python3 -m crossdb_migrate demo
PYTHONPATH=src python3 -m unittest discover -s tests -v
```

`preflight` 返回非零退出码即表示禁止发布。`demo` 会执行完整生命周期并输出源库/新库 p99、双写延长时长、镜像写入数和切换耗时。

## 迁移流程

```text
exact version lookup
        |
        v
semantic preflight ---- blocked --> stop
        |
        v
shadow reads (async) --> zero mismatch + p99 gates
        |
        v
dual write (source first, target ordered async)
        |
        v
validate window / optional extension <= 300s
        |
        v
fence writes -> drain -> checkpoint -> activate target
        |                                      |
        +---------- failure -> source <--------+
```

状态机为 `new -> preflight_passed -> shadowing -> validated -> dual_write -> complete`。任一步门禁失败都不能进入下一步；切换失败会撤销外部路由并回到源库。

## 指标如何落实

- **版本误判为零**：`VersionIdentity` 必须精确匹配注册表。不存在版本号规范化、特性探测或“最近版本”回退；未知版本抛出 `UnknownDatabaseVersion`，源/目标身份相同也会阻断预检。
- **字段语义错误为零**：逐字段比较逻辑类型、单位、编码、时区、NULL 约束、枚举 code/label、默认值、排序规则、整数宽度/符号和 decimal 精度。任何收窄、重映射或未声明映射都是 blocker。影子流量再逐请求比较源/目标结果，出现 1 个差异、执行错误或采样丢失都会阻止验证通过。
- **切换不超过 10 秒**：`MigrationLimits.cutover_timeout_s` 默认 10 秒且构造时禁止更大值。切换从写锁等待开始计时，双写队列必须在剩余期限排空，超时立即回滚。
- **双写窗口可延长 5 分钟**：窗口支持累计延长，`max_dual_write_extension_s` 默认且上限为 300 秒，超过 300 秒或窗口已过期时拒绝延长。
- **额外存储不超过源数据 30%**：预检要求显式 `StorageEstimate`，`extra_bytes / source_bytes <= 0.30` 才通过。比例口径包含影子索引、双写日志等迁移额外数据，不包含新库自身基线。
- **正常读 p99 不高于 150 ms**：源库和影子目标分别维护滚动延迟窗口；两边都需达到最小样本数且 p99 `<= 150 ms`，目标库未达到性能门禁时不能通过验证。影子入队开销也计入源读延迟。

## 接入方式

数据库驱动实现两个方法即可：

```python
class Store(Protocol):
    def execute(self, operation: Operation) -> object: ...
```

`Operation.kind` 为 `read` 或 `write`。`read` 返回值由 `canonical()` 规范化后比较；结构化映射、序列、Decimal、时间、枚举和二进制都有稳定表示。字段单位的真实换算不应依赖比较器，而必须在适配器写入前完成并由预检保证语义一致。

生产接入还需要提供这些回调：

- `fence_source` / `unfence_source`：停止/恢复源库接收新写入。
- `target_checkpoint`：双写队列排空后确认目标库 checkpoint 已追平源库。
- `activate_target` / `deactivate_target`：切换/撤销外部负载均衡或连接路由。
- 源库与目标库的持久化双写日志由适配器实现；日志容量纳入 `StorageEstimate.extra_bytes`。

影子读依赖目标库已由 snapshot + CDC 追平到源库基线；编排器不会为影子读再访问一次源库。

## JSON 清单

`examples/migration.json` 提供完整格式。核心字段：

- `source` / `target`：精确 `engine`、`version`、`features`，以及可选独立 schema。
- `schema`：源/目标共享时的声明；包含 `logical_type`、`unit`、枚举映射、精度和时区等语义。
- `storage`：`source_bytes` 和 `extra_bytes`。
- `limits`：只能等于或严于需求上限，构造时会校验。

## 代码结构

- `src/crossdb_migrate/schema.py`：字段语义比较与 blocker 分类。
- `src/crossdb_migrate/versions.py`：精确版本注册与解析。
- `src/crossdb_migrate/gates.py`：存储、影子一致性和 p99 门禁。
- `src/crossdb_migrate/runtime.py`：异步影子读、有序双写和窗口。
- `src/crossdb_migrate/migration.py`：状态机、切换期限和回滚。
- `src/crossdb_migrate/config.py`：严格 JSON 清单加载。
- `tests/`：针对硬性指标、失败路径和入口校验的单元测试。
