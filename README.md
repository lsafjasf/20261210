# DPISO 字典页错误隔离与有界恢复

纯 Python 标准库实现的 DPISO（`DPGISO01` / `DPPAGE01`）字典页隔离引擎。
字典页损坏时，只隔离损坏字典及其依赖闭包；健康字典、引用页和数据页仍可
逐字节恢复与校验。恢复过程流式读写、检查点原子提交，支持取消后续跑和
重复执行幂等。

## 核心保证

- 错误内容零输出：头部 CRC、负载 CRC 或依赖不安全的页面在读取路径直接失败，
  CLI 向 stderr 输出原因，stdout 为 0 字节，退出码为 `2`。
- 健康页可读率 100%：规划 ID 与损坏清单完全一致；40 个健康页的逻辑
  SHA-256 全部匹配，恢复文件与权威参考产物逐字节一致。
- 内存有界：使用 `os.pread` 和 1 MiB 分块，不整体载入 256 MiB 字典或
  展开后的引用页；字典条目按 `DENT` 偏移随机读取。
- 取消可恢复：每页先写临时文件、校验逻辑哈希、`fsync` 后原子替换，再更新
  `recovery-checkpoint.json`；续跑复用并复验已完成页。
- 故障分类精确：`failed_header_corruption`、`failed_own_corruption`、
  `failed_dependency_isolation` 三类互斥，依赖传播支持多跳闭包。

## 容器协议

```text
全局头 32B: magic DPGISO01, version u16, header_size u16, page_count u32
重复页:
  页头 132B:
    magic DPPAGE01
    page_id u32 @8
    kind u16 @12              # 1=dictionary, 2=reference, 3=data
    header_size u16 @14      # 固定 132
    payload_len u32 @16
    flags u32 @20
    payload_crc32 u32 @24    # zlib.crc32(payload)
    header_crc32 u32 @28     # zlib.crc32(page_header[0:28])
    logical_sha256 @32:64    # 恢复后逻辑页的 SHA-256
    dependency_count u32 @64
    dependency_ids u32[...] @68
  payload payload_len B
```

字典负载由定长 `DENT` 记录组成：`16B` 头（magic、entry_id、body_len、
body CRC32）+ `32 KiB` 条目体。引用页是紧凑令牌流：`u8 type=1 + u32
literal_len + literal slot`，随后是 7B 坐标 `u8 type=2 + u16 reserved +
u16 entry_index + u16 flags`。逻辑引用页按令牌拼接 `literal slot` 与对应
字典条目体，长度为 `tokens × (literal_size + entry_size)`。

## 目录

- `dpisol/format.py`：二进制常量、页头和 CRC/SHA 字段解析。
- `dpisol/archive.py`：`pread` 流式归档访问、分块复制、DENT 字典条目随机读。
- `dpisol/codec.py`：字典/数据原样物化，引用页流式展开并计算逻辑 SHA-256。
- `dpisol/planner.py`：完整性检查、依赖闭包传播和页面状态报告。
- `dpisol/store.py`：原子页文件、检查点、隔离清单和报告持久化。
- `dpisol/runner.py`：恢复调度、`cancel_after`/取消事件、续跑与幂等。
- `dpisol/cli.py` / `dpisol/__main__.py`：`inspect`、`evaluate`、`recover`、`read`。
- `dpisol/fixture.py`：可配置合成夹具和多损坏注入，供测试与超大场景扩展。
- `tests/`：5 个 unittest 契约测试，覆盖多损坏、依赖闭包、零输出、取消续跑。
- `scripts/run_acceptance.py`：256 MiB 真实压力夹具端到端验收。

## 快速验证

```bash
python3 -m unittest discover -s tests -v
python3 scripts/run_acceptance.py
```

验收脚本默认使用 `artifacts/stress-256/dictionary-pages.dpiso`（约 257 MiB、
60 页），输出 `artifacts/dpisol-acceptance-report.json`。它会执行两轮完整
恢复、第 8 页后取消、同目录续跑、全部哈希比对、20 个失败页 CLI 零输出检查
和 512 MiB RSS 门禁。

## CLI 示例

```bash
# 查看页头；--verify-crc 会流式校验全部负载 CRC
python3 -m dpisol inspect artifacts/stress-256/dictionary-pages.dpiso --json

# 分类、逻辑校验并与损坏计划对比，写出完整 JSON
python3 -m dpisol evaluate \
  artifacts/stress-256/dictionary-pages.dpiso \
  --corruption-manifest artifacts/stress-256/corruption-manifest.json \
  --report /tmp/dpisol-evaluation.json

# 完整恢复到目录（断点文件和清单自动写入）
python3 -m dpisol recover \
  artifacts/stress-256/dictionary-pages.dpiso \
  --output artifacts/dpisol-recovered

# 读取损坏页：stdout 为 0 字节，stderr 给出稳定错误，退出码 2
python3 -m dpisol read artifacts/stress-256/dictionary-pages.dpiso 100

# 读取健康页到 stdout 或文件
python3 -m dpisol read artifacts/stress-256/dictionary-pages.dpiso 20003 \
  --output artifacts/dpisol-page-20003.bin
```

## Python API 与取消续跑

```python
from pathlib import Path
from dpisol import Archive, IsolationPlanner, RecoveryConfig, RecoveryRunner
from dpisol.errors import RecoveryCancelled

with Archive("artifacts/stress-256/dictionary-pages.dpiso") as archive:
    plan = IsolationPlanner(archive).plan()
    out = Path("artifacts/dpisol-cancel-resume")

    first = RecoveryRunner(
        archive, plan,
        RecoveryConfig(output_dir=out, cancel_after=8, resume=False),
    )
    try:
        first.run()
    except RecoveryCancelled:
        pass

    resumed = RecoveryRunner(
        archive, plan,
        RecoveryConfig(output_dir=out, resume=True, verify_existing=True),
    )
    result = resumed.run()
    assert result.report["written_count"] == 40
    assert result.report["resumed_count"] == 8
```

也可以传入 `threading.Event` 作为 `cancel_event`；取消点位于页边界，已有页
始终通过临时文件原子替换和检查点保持一致。

## 实测结果

在当前容器的 256 MiB 压力夹具上：

- 总页数 60：健康 40，安全失败 20。
- 失败构成：6 个自身负载损坏、2 个页头 CRC 损坏、12 个字典依赖隔离。
- 健康 ID 与 `corruption-manifest.json` 的 `expected_healthy_ids` 完全一致。
- 40 个恢复文件的 SHA-256 与 `artifacts/stress-256/manifest.json` 及既有
  `recovered-cancel-resume/pages` 参考产物全部一致。
- 20 个失败页逐个执行 `dpisol read`：退出码均为 `2`，`stdout` 总字节数为 `0`。
- 取消 8 页后检查点恰有 `[102..107, 12003, 12004]`；续跑复用 8 页、新写 32 页，
  总计 40 页；再次运行全部命中检查点，新写页数为 0。
- 最终验收进程高水位 RSS 为 `25,544 KiB`（约 25 MiB）；单独运行
  `python3 -m dpisol recover` 的子进程峰值 RSS 约 `24,508 KiB`，均远低于
  512 MiB。
- `python3 -m unittest discover -s tests -v`：5 个测试全部通过。

`dpisol.fixture.FixtureConfig` 可调整字典分片数、条目大小、令牌数、损坏字典、
损坏引用页、负载损坏和页头损坏，用于构造更大字典与多损坏页组合；单元测试中的
小型多损坏场景已覆盖两条损坏字典闭包、同分片引用页自身损坏、数据页负载/头部
损坏以及取消续跑。

运行环境要求 Python 3.10+ 和 Linux 的 `os.pread`；仅使用 Python 标准库。
