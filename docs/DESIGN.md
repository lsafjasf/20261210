# 字符串表偏移关系预检模式 · 设计说明

面向“字符串表随机读取”的**偏移关系预检模式（offset-relationship
precheck）**：在任何随机访问发生之前，对偏移链做一次 O(N) 全量预检，
精确识别**内部倒序**与**越界范围**，随后只放行已证明安全的读取；
损坏条目被隔离并给出精确定位。项目仅依赖 Python 3 标准库。

## 1. 验收口径与实测结果

实测环境：Ubuntu 26.04（x86_64）、Python 3.14.4、标准库；基准与
`unittest` 均可直接运行。基准在多任务并行的机器上以 best-of 方式计时，
比率取同一索引流、同一进程内交替测量的最优值。

| SLO | 口径 | 目标 | 实测（默认规模） |
| --- | --- | --- | --- |
| 越界访问 | 守卫缓冲 `oob_attempts`（120 个注入故障的全部读取） | 0 | **0** |
| 合法字符串读取率 | 故障战役中未受影响条目逐字节比对 + 健康表全量 | 100% | **50,790/50,790**；健康表 **2,000/2,000** |
| 错误定位准确率 | 注入故障的 `(code, index)` 集合精确匹配 + 独立预言机交叉 | 100% | **120/120**；随机变异交叉 **300/300** |
| 随机读吞吐 | 预检读 vs 无校验基线，150 万次随机读 × 7 best-of | ≥ 基线 85% | **98.66%**（多轮 95.0%–101.5%） |
| 内存峰值 | `max(tracemalloc 峰值, ru_maxrss)`，50 万条 / 76.3 MiB 载荷 | ≤ 256 MB | **137.7 MiB**（tracemalloc 85.7 MiB，RSS 137.7 MiB） |

基准任一门限不满足即以退出码 1 结束；`tests/` 下 34 个契约测试全部通过。

## 2. 数据模型与 STB1 容器

核心模型与磁盘格式解耦：读取器接受任意 `(payload: bytes-like,
offsets: Sequence[int])`。偏移表是经典的“起始偏移”数组：

```
payload 长度 L；offsets = o[0..N-1]，o[i] 为第 i 个字符串的起始字节
字符串 i 的范围 end_i = o[i+1]（i < N-1）；最后一条 end_{N-1} = L
```

健康表满足 `0 <= o[0] <= o[1] <= ... <= o[N-1] <= L`，且每个派生范围
都在 `[0, L]` 内。磁盘容器 `STB1`（小端）布局：

| 区段 | 字段 | 宽度 |
| --- | --- | --- |
| 头部（28 B，`<4sHHQIB7s>`） | magic `STB1`、version=1、flags（bit0=8B 偏移）、`data_length` u64、`count` u32、`offset_width` u8（4/8）、reserved | 28 |
| 偏移表 | N 个 u32 或 u64 小端起始偏移（相对载荷区起点） | 4N/8N |
| 载荷区 | N 个 UTF-8/字节串首尾相接 | `data_length` |

`stringtable.format` 提供 `StringTableBuilder`、`encode_table`、
`decode_table`、`read_table_file`；头部魔数/版本/宽度/截断均有明确的
`StringTableFormatError`。默认偏移宽度为 u64（内存与基准），文件可写
u32（载荷 < 4 GiB 时），两种宽度均有往返测试。

## 3. 预检算法与定位约定

`precheck_offsets(data_size, offsets)` 单遍扫描、O(N) 时间、干净表零缺陷
对象分配。每条违规生成一个不可变 `OffsetDefect`（含 `code`、`index`、
`edge`、实际/期望偏移、`affected` 与中文描述），并汇总为
`PrecheckReport`（`ok`、`location_keys()`、`blocked_indices()`、
`reason_for(i)`、`summary()`）。三类缺陷与定位约定：

| 缺陷码 | 触发条件 | 定位 `index` | 受影响字符串 |
| --- | --- | --- | --- |
| `reversed_offset`（内部倒序） | `o[i] < o[i-1]`（i≥1） | 后退条目 i，边 `(i-1, i)` | `{i-1, i}` |
| `offset_out_of_bounds`（越界偏移） | `o[i] < 0` 或 `o[i] > L` | 偏移条目 i（= 字符串 i 起点） | `{i}` |
| `range_out_of_bounds`（越界范围） | 边界 `o[i] > L`，即字符串 `i-1` 的派生范围末端越过载荷 | 范围所属字符串 `i-1` | `{i-1}` |

倒序造成的 `[start,end)` 倒置（`end < start`）归并到同一条
`reversed_offset` 边上，避免同一根因重复计数；载荷层守卫对任何残余
非法范围再次拦截。预检**报告全部缺陷而非遇错即停**，因此多故障表也能
一次性给出完整错误地图。定位准确率以 `(code, index)` 集合的精确匹配
计量；`tests/test_precheck.py` 用手工构造的最小案例断言完整缺陷集合
（含交换、多重倒序、截断、负偏移、级联越界）。

## 4. 读取模式与零越界保证

`reader.py` 提供两个同布局读取器：

- `BaselineStringTable`：无校验直接计算 `[o[i], end_i)` 并切片，作为
  吞吐基线。Python 的 `bytes` 切片会把越界末端钳制到缓冲区末尾，因此
  裸读不会崩溃却会返回错误内容——这正是预检要消除的隐患。
- `PrecheckedStringTable`：构造时（或显式传入）运行预检，按报告分两条
  热路径：
  1. **预检通过（`report.ok`）**：整条偏移链已被证明满足
     `0 <= start <= end <= L`，读取走与基线同构的算术 + 直接切片，
     每读仅多一个模式分支，开销可忽略（实测比率 ≈ 99%）。
  2. **存在缺陷**：`blocked_indices` 与 `_reason` 把受影响条目隔离；
     请求被隔离下标时在触碰载荷**之前**抛出 `StringTableDefectError`
     （携带对应 `OffsetDefect`）；其余合法读取全部经过
     `CheckedBuffer.slice`，它显式校验
     `start < 0 or end < start or end > size`，违例时累加
     `oob_attempts` 并抛出 `BufferBoundsError`。

另有 `strict=True`：预检发现任何缺陷即在构造时抛 `PrecheckFailed`，
适合“坏表不得打开”的强门禁场景；默认非严格模式做**部分隔离**，使故障
被限制在局部，健康字符串保持 100% 可读（与任务指标一致）。

“越界访问为零”在两个层面成立：战役中所有坏条目在缓冲层之前被隔离，
合法读取的范围已由预检与守卫双重确认，`CheckedBuffer.oob_attempts`
恒为 0；守卫自身的越界拦截与计数由 `test_reader.py` 直接验证。

## 5. 性能与内存设计

- 预检是**一次性相位**：12 万条偏移扫描最优约 6.2 ms（50 万条约
  数十毫秒），相对百万级随机读可忽略；基准同时报告含预检的端到端比率
  （实测 97.35%）。
- 随机读热路径不做逐读字典/方法/计数开销：干净表直接切片；偏移表用
  `array('Q'/'I')` 紧凑存储，随机下标流用 `array('I')` 预生成，避免
  百万级 Python int 列表的内存与迭代噪声。
- 内存口径取 `tracemalloc` Python 分配峰值与进程 `ru_maxrss`（Linux
  单位 KB）的**更保守者**。内存场景为 50 万条、长度 96–224 B 的确定性
  表（载荷 76.3 MiB），并使用 `build_buffers()` 零拷贝路径避免建表时
  载荷的临时复制；实测保守峰值 137.7 MiB，距 256 MiB 有 46% 余量。

## 6. 验收战役与复现命令

```bash
# 34 个契约测试（精确定位、隔离语义、格式往返、SLO 战役小尺度）
python3 -m unittest discover -s tests -v

# 完整 SLO 基准：任一门限失败退出码非 0
python3 -m benchmarks.slo_benchmark

# 快速冒烟（小尺度，约 1 秒）
python3 -m benchmarks.slo_benchmark --quick

# 端到端行为演示（健康 / 倒序 / 越界截断）
python3 -m examples.demo_precheck
```

`benchmarks/slo_benchmark.py` 的故障战役使用确定性种子，三类注入：

- `reverse`：把某个 `o[v]` 回退到 `o[v-1]-1`（夹具字符串间隙 ≥ 48 B，
  保证只产生一条 `reversed_offset@v`）；
- `truncate`：把载荷截断到第 `v` 条字符串中部，期望集合为
  `range_out_of_bounds@v..N-2` 与 `offset_out_of_bounds@v+1..N-1`；
- `overflow`：把中间偏移改成 `L+随机量`，期望三条级联缺陷
  `offset@v / reversed@v+1 / range@v-1`。

每个试验都用独立的 `CheckedBuffer` 执行全量读取并统计合法率与越界
计数；另有 300 次随机变异（随机改偏移/交换/截断）与独立朴素预言机
`oracle_findings` 比对 `(code,index)` 集合。

## 7. 目录结构

```
stringtable/          仅依赖标准库的读取引擎
  errors.py           缺陷码、OffsetDefect、PrecheckReport、异常体系
  buffer.py           CheckedBuffer：范围校验 + 越界计数
  validate.py         precheck_offsets：单遍偏移关系预检与定位
  format.py           STB1 编解码、StringTableBuilder、文件读取
  reader.py           BaselineStringTable 与 PrecheckedStringTable
benchmarks/
  slo_benchmark.py     SLO 战役、吞吐对比、内存测量与门限退出
tests/                 34 个 unittest 契约测试
examples/demo_precheck.py  中文端到端演示
docs/DESIGN.md         本文档
```

## 8. 设计取舍与边界

- 表构造后视为不可变；预检结论绑定当时的 `(data, offsets)`，运行期
  变更缓冲区不属于支持场景。
- 预检只校验偏移关系与字节范围，不做 UTF-8 合法性扫描；`get_str` 按
  指定编码（默认 utf-8）解码，夹具与演示均为合法文本。
- 文件读取一次性载入 STB1；内存预算由基准场景与 256 MB 门限共同
  约束，超大表可直接使用 `(payload, offsets)` 内存 API 或自行分块。
- 基准数值随机器负载波动，门限判定基于 best-of 与同进程配对测量；
  单元测试不重复吞吐门限，避免共享机器上的时序 flake。
