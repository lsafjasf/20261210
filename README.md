# 跨进程代共享状态在线交接

SQLite 作为唯一权威存储，多个进程代通过 `epoch + semantic_key` 围栏共享状态。
旧代和新代可以同时运行，但任意时刻只有一个 epoch 能提交写账本。

## 保证

| 指标 | 实现 |
| --- | --- |
| 10 秒内完成交接 | `prepare -> cutover -> verify -> commit` 四步，切换点是一次 SQLite 事务 |
| 错代写入为零 | 写事务内重读权威快照，并由 `write_ledger` 触发器二次校验 |
| 状态污染为零 | 每条记录必须引用同键、同 revision、同 epoch、同语义键的账本行 |
| 内存增量 ≤ 128 MB | 常驻结构只有定长计数器、小窗口延迟样本和 SQLite 连接 |
| 吞吐下降 ≤ 20% | 非活动代只做只读轮询，不占用写锁；切换后自动恢复写 |
| 回退 ≤ 2 秒 | 回退只改一个元数据事务，不复制数据、不重放历史 |

语义键不是简单的展示版本号，而是版本、键编码、值编码、revision 语义、
checksum 算法、追加账本格式和权威规则的规范摘要。因此语义键相等时，
两代的写含义相同；不等时协调者在 prepare 阶段直接拒绝。

## 结构

- `sharedstate/contract.py` — 语义契约与兼容性判定。
- `sharedstate/schema.py` — 权威表、账本和外键代际围栏触发器。
- `sharedstate/store.py` — 写路径、交接状态机、校验与回退。
- `sharedstate/worker.py` — 独立进程工作负载及单次故障注入入口。
- `sharedstate/supervisor.py` — 双进程端到端验收与报告。
- `run_acceptance.py` — 生成 `artifacts/handoff_report.json`。

## 运行

```sh
python3 run_acceptance.py
python3 -m unittest discover -s tests -v
```

单次错代写入可独立复现：

```sh
python3 -m sharedstate.worker --db artifacts/acceptance-run/shared-state.db \
  --epoch 1 --semver 9.9.9 --once --once-key chaos:semantic-test
echo $?  # 3 = 语义版本不匹配；2 = epoch 已过期
```

Python API：

```python
from sharedstate import SharedStateStore

store = SharedStateStore("shared-state.db")
store.initialize(active_epoch=1)
store.register_generation(2, label="new", semantic_version="1.4.2")

prepare = store.prepare_handoff(1, 2)
store.cutover(prepare.handoff_id)
state = store.verify_state(expected_epoch=2)
store.commit_handoff(prepare.handoff_id, state=state, verify=False)
```

回退调用 `store.rollback(handoff_id)`；回退后旧 epoch 立即重新获得写权威。
