# 文件代际清理：交接、回退与恢复设计

## 目标与承诺

| 指标 | 承诺 | 实现手段 |
| --- | --- | --- |
| 查询失效 | 0 次 | 读者只解析 `current` 符号链接；切换用临时链接 + `rename(2)` 原子发布 |
| 恢复时间 | ≤ 20 秒 | 回退仅做硬链接重建，无数据拷贝；逐条目提交、崩溃可续跑 |
| 回退成功率 | 100% | 删除前每个文件都在受保护回退树中登记硬链接并校验 inode |
| 清理时长 | 单次最长 5 分钟 | `CleanupBudget(max_seconds=300)` 到点即持久化暂停 |
| 额外空间 | ≤ 15% | 回退树全部为硬链接，额外成本只有目录项，数据块零复制 |
| 悬空引用 | 回退后为 0 | 先恢复并校验完整旧代，最后才把 `current` 指回旧代 |

## 磁盘布局

```
<root>/
  current -> generations/<active_id>      # 唯一读入口，原子切换
  generations/
    <old-id>/...                          # 退役代（清理目标）
    <new-id>/...                          # 候选代（完整发布后才能被引用）
  state/
    state.json                            # 阶段、revision、四方所有权
    cleanup.lock                          # flock 互斥锁，进程退出自动释放
    runs/<run_id>/
      handoff.json                        # 带 SHA-256 摘要的交接清单
      events.jsonl                        # 追加写审计事件，fsync 落盘
      rollback-tree/...                   # 旧代文件的硬链接备份
```

## 状态机

```
idle
  └─ prepare_handoff + commit_handoff
staged
  └─ current 原子指向新代
new_active
  └─ run_cleanup_pass
cleanup_running ──预算耗尽/崩溃──▶ cleanup_paused
  │                                   │
  │                              resume 继续清理
  ▼                                   ▼
completed ◀──────────── 全部条目删除完毕
  │
cleanup_running / cleanup_paused / new_active / completed
  └─ rollback（恢复全部已删文件 → 校验 → 原子切回旧代）
rolled_back
```

## 所有权模型

`state.json.ownership` 在任何阶段都显式命名四个角色，杜绝无主文件：

- `serving`：当前 `current` 指向的活动代；
- `candidate`：已暂存或已激活的新一代（清理期间继续保留显式属主记录）；
- `cleanup`：退役旧代，含 run id、属主 worker、状态与取消标记；
- `rollback_backup`：受保护的硬链接回退树，含条目数与根路径。

## 关键不变量

1. 删除任何旧代文件前，其硬链接备份必须存在且 inode 与清单一致，否则拒绝删除。
2. 回退期间先恢复全部缺失名称，逐文件 SHA-256/大小校验通过后才切换指针。
3. 所有状态写入走临时文件 + `os.replace` + 目录 fsync，并带单调递增 `revision`。
4. 路径与代际 ID 经过白名单校验，拒绝绝对路径、`..` 穿越和空段。
5. 互斥锁基于 `flock`：活进程持锁时第二个 worker 立即得到 `LockBusy`；进程死亡后
   内核自动释放锁，新进程可安全接管并通过 `recover()` 续跑。

## 恢复语义（recover）

| 崩溃阶段 | 恢复动作 |
| --- | --- |
| `staged` | 依据 `current` 实际指向补完 cutover，进入 `new_active` |
| `cleanup_running` | 持久化降级为 `cleanup_paused`，等待显式续跑或回退 |
| `cleanup_paused` | 保持暂停，返回 `cleanup_waiting_resume` |
| `rolling_back` | 直接续跑回退，完成后进入 `rolled_back` |
| 稳定阶段 | 幂等 no-op，记录 `last_recovery` |
