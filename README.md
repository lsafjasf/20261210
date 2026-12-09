# 列式数据访问：字典引用隔离模式

为列式存储引擎新增 **字典引用隔离模式（dict-ref isolation）**。当多个列块
共享同一字典时，每个列块通过绑定列边界的守卫引用访问字典；故障被限制在所属
列块内，错误列输出类型零值，健康列保持 100% 读取。

## 目录结构

```
columnar/            引擎源码（仅依赖 Python 标准库）
  enums.py           隔离模式、列数据类型与零值定义
  errors.py          异常体系与故障记录
  dictionary.py      共享不可变字典与跨列 LRU 缓存
  dict_ref.py        字典引用：裸指针 vs. 带边界守卫的隔离引用
  column.py          列块：字典索引数组、故障标记、隔离物化
  table.py           表布局、查询扫描、谓词与读取率统计
  builder.py         多列块共享字典的建表辅助
tests/               17 个 unittest 契约测试
benchmarks/          SLO 基准（p99、读取率、元数据、缓存、内存峰值）
examples/            端到端行为演示
docs/DESIGN.md       设计说明与 SLO 口径
```

## 快速开始

```bash
# 行为演示：默认模式中止扫描 vs. 隔离模式仅零值化错误单元
python3 -m examples.demo_isolation

# 契约测试
python3 -m unittest discover -s tests -v

# SLO 基准（任一指标越界则退出码非零）
python3 -m benchmarks.slo_benchmark
```

## 两种模式

| 维度 | `DEFAULT` | `DICT_REF_ISOLATION` |
| --- | --- | --- |
| 字典引用 | 裸指针描述符（8B） | 边界守卫描述符（12B） |
| 越界索引 | 抛 `DictionaryReferenceError`，整次扫描中止 | 抛 `ColumnFaultError` 并在列块内捕获，单元输出零值 |
| 块级故障 | 同样中止 | 整块输出零值，故障记入 `FaultTracker` |
| 字典负载 | 共享、不可变 | 共享、不可变，零拷贝 |
| 缓存 | 跨列共享 LRU | 跨列共享 LRU，命中率不降级 |

## 验收 SLO 与实测

基准在 8 个行组 × 5 列（3 列共享 256 项字典、2 列共享 64 项字典）的确定性
数据集上运行 200 次查询；内存口径取 `tracemalloc` 与进程 RSS
（`ru_maxrss`）中更保守者，内存场景放大到每行组 10 万行（400 万单元）。

| SLO | 上限/要求 | 实测 |
| --- | --- | --- |
| 健康列读取率 | 100% | 100.00% |
| 错误列输出 | 全部零值 | 零值率 100.00% |
| 查询 p99 | ≤ 150 ms | ≈ 41–56 ms |
| 元数据多读 | ≤ 10% | 9.09% |
| 缓存命中率下降 | ≤ 5 pp | 0.00 pp |
| 内存峰值 | ≤ 512 MB | < 380 MB（RSS 口径） |

指标口径与设计细节见 `docs/DESIGN.md`。
