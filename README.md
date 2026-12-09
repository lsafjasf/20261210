# 字符串表读取 · 偏移关系预检模式

为字符串表随机读取新增 **偏移关系预检模式（offset-relationship
precheck）**：在随机访问前对偏移链做一次 O(N) 扫描，识别**内部倒序**
（`offsets[i] < offsets[i-1]`）与**越界范围**（派生 `[start,end)` 越过
载荷末尾），把每个缺陷精确定位到条目（`code + index + edge + affected`）。
预检通过的表走与基线同构的快速读路径；存在缺陷的表按条目隔离，合法
字符串保持 100% 可读，载荷层越界访问为 0。仅依赖 Python 标准库。

## 快速开始

```bash
# 端到端演示：健康表 / 内部倒序 / 越界截断
python3 -m examples.demo_precheck

# 34 个契约测试（精确定位、隔离语义、STB1 往返、SLO 战役）
python3 -m unittest discover -s tests -v

# SLO 基准（任一指标越界则退出码非零）
python3 -m benchmarks.slo_benchmark

# 约 1 秒的小尺度冒烟
python3 -m benchmarks.slo_benchmark --quick
```

## 30 秒 API

```python
from stringtable import (
    StringTableBuilder,
    BaselineStringTable,
    PrecheckedStringTable,
    precheck_offsets,
)

builder = StringTableBuilder()
builder.add_many(["apple", "香蕉", "cherry"])
data, offsets = builder.build()          # 也可 builder.write("t.stb")

report = precheck_offsets(len(data), offsets)   # 随机访问前的偏移关系预检
assert report.ok

reader = PrecheckedStringTable(data, offsets, report=report)
reader.get_str(1)                        # "香蕉"，随机访问

# 损坏表：预检给出精确定位，读取器隔离坏条目而不发生越界
bad = list(offsets); bad[2] = bad[1] - 1
bad_report = precheck_offsets(len(data), bad)
bad_report.summary()                     # reversed_offset @index=2, edge=(1,2)
safe = PrecheckedStringTable(data, bad, report=bad_report)
safe.get_str(0)                          # 合法条目照常读取
safe.get_bytes(2)                        # 抛 StringTableDefectError（携带缺陷定位）
```

## 两种读取路径

| 维度 | `BaselineStringTable`（基线） | `PrecheckedStringTable`（预检模式） |
| --- | --- | --- |
| 偏移校验 | 无，直接 `data[o[i]:o[i+1]]` | 访问前 O(N) 全量预检，报告全部缺陷 |
| 内部倒序 | 可能切出倒置/错误区间 | `reversed_offset` 精确定位边与受影响条目 |
| 越界范围 | Python 切片静默钳制，返回错误内容 | `offset/range_out_of_bounds` 定位；守卫缓冲拦截 |
| 坏表行为 | 读出错误数据 | 默认隔离受影响条目，合法条目 100% 可读；`strict=True` 直接拒绝打开 |
| 越界计数 | 无 | `CheckedBuffer.oob_attempts` 全程可测，战役恒为 0 |
| 随机读吞吐 | 基准 100% | 实测 **≈ 95–101%**（门限 ≥ 85%） |

## 验收 SLO 与实测

基准在确定性数据集（120 个注入故障战役 + 300 次独立预言机随机变异 +
2,000 条健康表全量读取；吞吐 12 万条表上 150 万次随机读 × 7 best-of；
内存场景 50 万条 / 76.3 MiB 载荷）上运行，口径见 `docs/DESIGN.md`。

| SLO | 要求 | 实测 |
| --- | --- | --- |
| 越界访问 | 0 | **0** |
| 合法字符串读取率 | 100% | **100.00%**（战役 50,790/50,790；健康 2,000/2,000） |
| 错误定位准确率 | 100% | **100.00%**（120/120 精确集合；预言机 300/300） |
| 随机读吞吐 / 基线 | ≥ 85% | **98.66%**（含预检扫描端到端 97.35%） |
| 内存峰值 | ≤ 256 MB | **137.7 MiB**（`ru_maxrss` 与 tracemalloc 保守口径） |

## 目录结构

- `stringtable/errors.py`：缺陷码、`OffsetDefect`、`PrecheckReport`、异常体系
- `stringtable/buffer.py`：`CheckedBuffer` 范围校验与越界计数
- `stringtable/validate.py`：`precheck_offsets` 单遍偏移关系预检与定位
- `stringtable/format.py`：STB1 二进制格式、`StringTableBuilder`、文件读写
- `stringtable/reader.py`：`BaselineStringTable` 与 `PrecheckedStringTable`
- `tests/`：34 个 `unittest` 契约测试
- `benchmarks/slo_benchmark.py`：SLO 战役 / 吞吐对比 / 内存门限（退出码判定）
- `examples/demo_precheck.py`：中文端到端演示
- `docs/DESIGN.md`：格式、算法、定位约定与性能/内存口径

设计细节与指标口径见 [`docs/DESIGN.md`](docs/DESIGN.md)。
