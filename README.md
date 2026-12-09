# lsm-recovery

带恢复保证的 LSM 存储引擎参考实现（纯 `std`，零依赖）。重点是**打开流程**：
清单重建、代际核验、按文件组隔离，以及可核验的恢复预算。

## 打开模式（`recovery::OpenMode`）

- `Normal` — 重放清单（MANIFEST）。清单尾部损坏/截断（不完整清单）时，
  有效前缀正常打开；仅被丢失尾部引用的文件以"孤儿"形式被识别并按组隔离，
  **不阻塞其余数据**。
- `RebuildManifest` — 忽略现有清单，扫描磁盘上的 SST 页脚重建版本状态，
  写出全新清单。
- `VerifyGenerations` — 在正常打开之上，逐文件核验磁盘页脚的代际/文件组
  与清单记录一致；不一致即隔离该文件组。

## 隔离与修复

- 隔离单位是**文件组**（同一次 flush/compaction 产生的文件共享 `group_id`）。
  验证失败、孤儿、清单引用的缺失文件都只隔离所属组，其余组照常服务。
- 被隔离文件移入 `quarantine/`，随后并行修复：读取每个文件的有效前缀
  （CRC 校验），按 `(key, max seq)` 合并，重新写入新的 SST 并登记进清单。
  数据是**修复**而非丢弃。
- WAL 保留一代冗余（`wal_retention`）。重放时除未落盘记录外，还会重放
  落在被隔离文件 seq 区间内的记录，因此最新一代 SST 损坏也能完整恢复。

## 保证（由测试验证）

- **已提交键遗漏为零**：提交 = WAL fsync 成功。恢复 = 存活 SST + 隔离修复
  + WAL 重放的并集；模型测试（随机 put/delete/flush/compact + 随机截断
  清单）逐键比对，零遗漏。
- **查询错误为零**：打开前对所有存活文件做完整 CRC 校验，损坏文件在打开
  完成前已被隔离修复；打开成功后 `get` 不会遇到损坏数据。
- **恢复限时 20 分钟**：`RecoveryOptions::max_recovery_time`，超时返回
  `Error::BudgetExceeded`。
- **恢复并发可降 50%**：`min_concurrency_ratio = 0.5`，实际工作线程数
  记录在 `RecoveryReport::threads_used` 并核验不低于下限。
- **磁盘放大不超过 20%**：`max_disk_amplification = 1.2`，按
  `恢复写入字节 / 恢复数据字节` 计量（隔离文件 + 被重放 WAL），写入仅为
  修复 SST 与重放落盘，实测约 1.0。

## 布局

- `src/sst.rs` — SST 写入/读取，条目级 CRC + 页脚（代际、组、key 范围、seq 区间）
- `src/wal.rs` — 预写日志，CRC 帧，崩溃尾部安全截断
- `src/manifest.rs` — 版本编辑日志（Snapshot/AddFile/RemoveFile/SealGeneration）
- `src/db.rs` — memtable、flush、全量 compaction、点查
- `src/recovery.rs` — 打开流程：三种模式、隔离、并行修复、预算核验
- `tests/recovery.rs` — 故障注入测试（截断/篡改清单、篡改代际、损坏 SST、随机模型）

## 运行

```sh
cargo test
```

若 `/tmp` 空间不足，设置 `TMPDIR` 或 `LSM_TEST_TMP` 指向有余量的目录。
