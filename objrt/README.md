# objrt — 对象运行时：持有关系推断 + 工作集回收

一个 C++17、零外部依赖的对象运行时，提供句柄化对象生命周期、基于根与
推断边的持有关系推断，以及按工作集、带 60 秒安全宽限期的延迟回收。

## 构建与验证

```bash
make all     # 静态库 + 3 个测试 + SLO 基准
make test    # 正确性 / 并发 / 墙钟宽限期
make bench   # 24 小时模拟 + 延迟 + RSS
```

如系统 `/tmp` 为满的 tmpfs，可指定其他临时目录：

```bash
TMPDIR=$PWD/.tmpbuild make all
```

## 两种新增能力

### 1. 持有关系推断（retention inference）

- 显式根 `addRoot/rootStore` 表示确定性存活锚点（全局表、缓存等）。
- 推断边 `inferHold(a,b)` 与容器槽位 `setSlot(parent,slot,child)` 统一建模为
  带引用计数的有向边，支持多源持有与重复注册。
- 每次回收从「根 + 所有未关闭句柄 + 所有 pin」做 BFS，得到精确存活集；
  句柄已关闭但仍存活的对象即「被保留对象」。
- `reportRetained()` 输出每个被保留对象的 id、保留起始时间、是否根直接引用，
  以及从某个根出发的完整保留路径，用于定位“关了句柄却没释放”的对象。

### 2. 按工作集回收（working-set reclamation）

- 每次 `touch`/创建更新最近使用时间，`metrics()` 报告活跃工作集对象数与字节。
- 回收只在调用方选择的安全时点 `runReclaim()` 发生，绝不在业务路径上突然释放。
- 不可达对象进入宽限期：连续不可达满 `grace_ms`（默认 60000ms）才释放；
  期间若重新变为可达（重新挂根、重建边等），计时立即清零，因此清理可延后
  60 秒，但不会误释放任何仍被引用的对象。
- 进行中的操作可用 `pin/pinById` 无条件保护对象，结束后 `unpin`。

## 零误释放保证

1. 句柄带代际编号：关闭即令该代失效，id 复用后旧句柄仍判定为无效，杜绝悬挂引用。
2. 存活判定完全由 BFS 决定，根、开放句柄、pin、推断边任一存在即存活。
3. 释放前对每个候选再做一次根/句柄/pin 防御性复核，异常计入 `metrics.false_frees`。
4. 8 线程、1ms 激进口宽限的压力测试与基准中的影子存活模型均校验误释放为 0；
   AddressSanitizer、UndefinedBehaviorSanitizer、ThreadSanitizer 全部通过。

## 虚拟时钟

`Config::virtual_clock=true` 时由 `runReclaim(advance_ms)` 驱动确定性虚拟时钟，
使 24 小时负载可在数秒内完成模拟；默认 `false` 使用 `steady_clock`，对应生产路径。

## SLO 实测结果（本机，g++ 15 -O2）

基准 `bench/bench_slo.cpp` 模拟 24 小时、每 30 秒一个安全点、2880 个 tick、
共 30.8 万个对象的创建/关闭，其中约 1/8 经过临时推断持有：

| 指标 | 要求 | 实测 |
| --- | --- | --- |
| 24h 内存增长 | < 10% | 1.22% |
| 业务 API p99 延迟 | <= 200 ms | 0.0019 ms |
| 回收扫描 p99 延迟 | （附带） | 2.50 ms |
| RSS 峰值 | <= 512 MB | 109 MB |
| 误释放活跃引用 | 必须为 0 | 0（影子模型 + 内部自检） |

## 目录结构

```
include/objrt/runtime.h  公共 API 与配置/指标结构
src/runtime.cpp          句柄表、推断图、BFS、宽限回收
tests/                   生命周期、安全并发、墙钟宽限期测试
bench/bench_slo.cpp      24h 增长 / p99 / RSS / 零误释放基准
```
