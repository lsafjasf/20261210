# 会话存储跨两实例迁移

本项目实现一个可运行的双实例会话存储迁移模式：源实例 `instance-a` 到目标实例 `instance-b` 的快照迁移、增量有序复制、原子切流、回滚探针和延迟保留清理。客户端在切换窗口内继续使用同一会话 ID、登录身份和权限代际；重复登录通过请求 ID 与登录键幂等收敛。

## 验收指标

| 要求 | 实现/验证方式 | 最近全量运行结果 |
| --- | --- | --- |
| 10 秒内完成切换 | `MigrationCoordinator.migrate()` 计时并检查 `elapsed_s` | 主场景约 `0.021s` |
| 回退后 5 秒内可读新会话 | 回滚前排空反向复制，回滚后立即读取探针并计时 | 约 `0.01ms` |
| 重复登录为零 | `request_id` 幂等索引 + `login_key` 复用索引 + 并发线程测试 | 24 个重复请求只创建 1 个会话 |
| 会话丢失为零 | 快照校验和、双实例指纹、逐会话心跳计数比对 | 900/220 会话均无缺失 |
| 旧会话延迟 30 分钟清理 | `RetentionQueue` 使用 `due_at=now+1800s`，逻辑时钟验证边界 | 到期前保留，到期后回收 |
| 内存增量不超过 128 MB | 逻辑计量 + `/proc/self/status` RSS 增量 | 7000 会话 RSS 增量约 `20.5 MiB` |
| 传输抖动/重复不破坏一致性 | 延迟、首次失败重试、重复操作投递和 `op_id` 去重 | 3 个混沌种子全部通过 |

## 目录结构

- `session_migration/models.py`：会话、登录请求、操作、快照、保留项和常量。
- `session_migration/store.py`：线程安全会话存储、幂等索引、操作日志和指纹。
- `session_migration/transport.py`：JSON 往返、延迟、瞬时失败和重复投递的传输抽象。
- `session_migration/retention.py`：30 分钟延迟保留队列与到期回收。
- `session_migration/replication.py`：单发送线程 FIFO 有序复制队列。
- `session_migration/migration.py`：快照迁移、校验、切流、反向复制和回滚协调。
- `session_migration/workload.py`：多线程心跳、重复登录、登录键复用和探针负载。
- `session_migration/verification.py`：丢失、代际、心跳、复制和回滚断言。
- `session_migration/benchmark.py`：五场景验收套件与命令行入口。
- `tests/`：22 个 `unittest` 用例，覆盖核心不变量和端到端门禁。

## 快速运行

```bash
python3 -m unittest discover -s tests -v
python3 -m session_migration.benchmark --output artifacts/acceptance-report.generated.json
```

缩小内存专项的冒烟运行：

```bash
python3 -m session_migration.benchmark --memory-sessions 100 --output .scratch/smoke-report.json
```

基准套件包含 `main`、`memory_retention`、`chaos-seed-7`、`chaos-seed-42` 和 `chaos-seed-2026`。命令退出码为 `0` 当且仅当 `checks.suite_all_gates_passed` 为真。

## 设计要点

切流前先传输并加载完整快照，再用规范化 SHA-256 指纹确认两个实例状态一致。切流后所有新写进入当前活动实例，并由单一 FIFO 复制线程按提交顺序发送到备用实例；每个操作携带全局唯一 `op_id`，传输重复投递时备用实例只应用一次。回滚前先排空复制队列并再次比对指纹，因此回滚只是把路由切回已同步的源实例，新会话可立即读取。

当前传输层是确定性的进程内模拟，便于在无外部依赖和固定种子下复现验收；`InProcessTransport` 的方法边界对应真实 RPC/消息队列，可替换为网络实现而不改变协调器和存储不变量。

Repository initialized for 20261210.
