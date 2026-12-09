# 可恢复安全压缩设计

## 1. 问题

压缩会同时处理未完成输出、删除标记和多代记录。如果直接覆盖旧文件、边写边发布，
任意终止点都可能留下部分可见数据，或让旧 put 与已删除 key 重新组合。

本实现把压缩定义为“对某一 manifest 代际生成一个完整替代版本”：

1. 输入分段不可变；
2. 输出分片先进入 staging；
3. 全部分片和版本元数据 `fsync` 后，以目录改名完成密封；
4. 最后仅原子替换 manifest，作为唯一可见边界；
5. manifest 提交后旧输入才不再被引用。

## 2. 磁盘布局

```text
root/
  manifest.json          # 唯一可见边界，JSON + 原子 rename
  .manifest.lock         # 写者与压缩提交的短临界区
  .compaction.lock       # 同一时刻只允许一个压缩器
  segments/              # 不可变追加日志
  jobs/<op-id>/state.json
  staging/<op-id>/       # 未提交分片
  versions/<op-id>/      # 已密封、可能尚未切换 manifest
```

`manifest.json` 记录：当前代际、下一个序列号、活动分段、最近提交的压缩任务。
每个输出分片有大小和 SHA-256；版本目录另有 `version.json` 描述分片清单。

## 3. 提交协议

### 3.1 分片检查点

压缩器流式归并所有输入，按 key 边界切分片。默认 8 MiB 阈值，输入消费量和输出
字节量任一达到阈值都会在完整 key 组后切开。每个分片执行：

1. 写 `part-N.jsonl.tmp`；
2. flush + file `fsync`；
3. `os.replace` 为不可变分片名；
4. `fsync` staging 目录；
5. 原子写 job `state.json`，记录该分片元数据和所有输入游标；
6. 进入下一分片。

崩溃发生在第 3 步与第 5 步之间时，已改名分片没有检查点，恢复会删除并重写；发生
在第 5 步之后时，从保存游标继续。检查点不会跨 key 组，因此重做不会产生半条 key，
也不会产生重复 key。

只有删除输出的纯墓碑区段也可推进游标并在不改动已提交分片的情况下写检查点，
避免“全是删除”的超大输入每次从头扫描。

### 3.2 密封

归并完成后：

1. 重新校验分片大小和 SHA-256；校验线程数受 worker 预算控制；
2. 在 staging 原子写 `version.json`；
3. staging 目录原子改名为 `versions/<op-id>`；
4. `fsync` versions 目录；
5. 状态切换为 `sealed`。

此阶段产物仍不在任何 manifest 中，对读者不可见。

### 3.3 提交

提交在 `.manifest.lock` 内完成：

1. 重新读取当前 manifest；
2. 校验启动时快照仍是当前分段列表的前缀；
3. 将状态写成 `committing` 并预写目标 generation；
4. 新 manifest 使用 `compact-<op-id>` 版本分段替换旧前缀，并保留压缩期间追加的尾段；
5. 原子写 manifest 并 `fsync` 文件与目录；
6. 状态切换为 `committed`。

第 3 步之后崩溃但 manifest 尚未切换：重启仍可按目标 generation 重新提交。

第 5 步之后崩溃但状态尚未切换：重启通过 manifest 的 `commit_id` 和预写目标
generation 识别提交已完成，不会重复生成版本。

## 4. 删除标记与并发写入

压缩输入是 manifest 中的全部活动分段，因此全量输出代表完整逻辑快照。最新记录为
`del` 且开启 `drop_tombstones` 时，该 key 不写入输出；manifest 原子切换后旧 put
不再可达，删除不会复活。

若调用方需要保留墓碑，可使用 `drop_tombstones=False`；读取端仍将墓碑解释为不存在。

压缩期间普通写者只做追加并短暂持有 manifest 锁。提交时若当前 manifest 仅比快照
多出尾部日志，则新版本后接这些尾段一起发布；快照期间的新 put/delete 因此不会丢失。
若 manifest 前缀已被其他压缩改变，任务判定快照失效并重试。

## 5. 故障矩阵

| 终止位置 | 可见状态 | 恢复动作 |
| --- | --- | --- |
| 分片临时文件 fsync 后 | 旧 manifest | 删除临时文件，从上一游标重做 |
| 分片改名后、检查点前 | 旧 manifest | 删除未记账分片，重做 |
| 分片检查点后 | 旧 manifest | 从新游标做下一分片 |
| version.json 写入后 | 旧 manifest | 重验分片并继续密封 |
| versions 目录改名后 | 旧 manifest | 不重做归并，继续提交 |
| sealed 状态后 | 旧 manifest | 重新提交 |
| committing 状态后、manifest 前 | 旧 manifest | 按目标 generation 提交 |
| manifest 原子替换后 | 新 manifest | 识别 commit_id，不重复产出 |
| committed 后 | 新 manifest | 幂等返回 |

## 6. 恢复时间与资源

恢复成本上界是“最后一个未检查点分片 + 密封校验 + manifest 切换”，不是全量输入。
默认分片阈值 8 MiB，基准使用 512 KiB 制造更频繁检查点；120000 次变更、3 次硬终止
的最坏恢复实测约 3 秒，远低于 600 秒预算。

内存方面：

- 归并只为每个输入文件保留一个当前记录，内存与 key 基数无关；
- 每次只写一个输出分片，不构造全量结果；
- SHA-256 线程以 1 MiB 块流式读取；
- RSS 超过 512 MiB 的 75% 时，worker 上限减半；超过硬上限直接报错。

worker 初始上限为 CPU 核数的一半，满足“可降到 50%”的并行度约束。压缩主归并保持
单流以控制内存和确定性，分片校验使用有界线程池并行执行。

## 7. 模块地图

- `compaction/model.py`：记录、manifest、游标、分片和任务状态。
- `compaction/fsutil.py`：file/dir `fsync`、原子 JSON、flock 锁。
- `compaction/storage.py`：不可变段写入、manifest 发布、固定快照读取。
- `compaction/merge.py`：带字节游标的流式 key 组归并。
- `compaction/engine.py`：分片检查点、密封、提交和恢复状态机。
- `compaction/resources.py`：RSS 监控与 worker 降级。
- `tests/test_crash_recovery.py`：每个持久化栅栏的硬终止验证。
- `scripts/benchmark.py`：恢复时间、RSS、复活与重复产出门禁。
