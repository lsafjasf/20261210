# 在线交接设计

## 权威模型

`meta` 只有一行：`active_epoch`、`active_semver`、`active_semantic_key`、
`authority_seq`、`phase`。所有进程都从这一行判断当前权威，不依赖本地缓存。

`generations` 保存每代的 `semver` 与 `semantic_key`。兼容性检查不是比较字符串，
而是比较语义键，并要求：

1. 旧代与新代 epoch 不同；
2. 旧代为当前活动 epoch；
3. 旧代语义键等于当前权威语义键；
4. 新代语义键等于当前权威语义键；
5. 旧代与新代语义键相等。

这五项在 prepare 和 cutover 各检查一次；worker 每次写事务内重新读取当前权威。

## 写路径

1. `BEGIN IMMEDIATE` 先取得写锁，随后读取 `meta`；
2. epoch 不等则返回 `reason=epoch`，语义键不等则返回 `reason=semantic`；
3. 计算 revision，先追加 `write_ledger`，再更新 `records`；
4. 账本触发器再次核对 writer epoch、语义键和 authority sequence；
5. 记录触发器要求 `last_seq` 指向同键、同 revision、同摘要的账本行。

即使调用方绕过 Python API 直接执行 SQL，触发器仍会拒绝错代写或伪造 lineage。

## 状态机

```text
stable(e1)
  prepare(e1 -> e2)      兼容性校验，生成 10 秒 deadline
  cutover                单事务切换 active_epoch / semantic_key / authority_seq
  verify                 一致性快照校验记录、账本、摘要与 SQLite integrity
  commit                 进入 stable(e2)
       |
       +-- rollback      单事务切回 active_epoch=e1
```

cutover 是唯一线性化点。与 cutover 并发到达的写事务按 SQLite 写锁顺序定序：
先取得锁的旧代写算切换前提交，之后取得锁的旧代写看到新 epoch 并被拒绝。

## 校验与可观测性

`verify_state` 在一个读事务快照中检查：

- 每条记录的值摘要与记录校验和；
- 每条账本的校验和；
- 记录的 writer epoch 是否对应已注册代；
- 记录与活动权威的语义键是否一致；
- `chaos:` 前缀污染记录是否为零；
- `PRAGMA integrity_check`。

`authority_events` 记录 bootstrap、prepare、cutover、commit、rollback，
`write_ledger` 只允许追加，触发器禁止 UPDATE 和 DELETE。

## 内存与吞吐

worker 只保留计数器、最多 4096 个延迟样本和一个 SQLite 连接。非活动代做
只读 meta 轮询，不执行写事务，因此不会与活动代争抢写锁。交接期吞吐测量
使用账本新增行除以窗口时间；基线使用同一 worker 在稳定旧代的账本新增率。

回退不需要扫描或复制状态，只切回 `meta.active_epoch` 并让当前离线代在下一次
轮询时恢复写，因此耗时是单事务量级。
