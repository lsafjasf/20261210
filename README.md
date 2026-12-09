# 20261210

Repository initialized for 20261210.

## 差分编码读取 —— 引用区隔离模式

`diffcodec/` 提供两种差分编码读取器：

- `baseline.py`：单链差分 + 单一整体 CRC（性能/体积对照基线）。
- `isolated.py`：引用区隔离模式，每个基准窗口独立持有锚点、方向标记、
  长度与头部/body 双重 CRC，损坏被限制在单窗口内，可独立验证方向与边界。

### 快速使用

```python
from diffcodec import IsolatedEncoder, IsolatedReader

IsolatedEncoder(window_size=4096).encode_stream(iter(values), "stream.bin")

# 只产出通过全部校验的窗口值；损坏窗口不产出任何值
for value in IsolatedReader("stream.bin").iter_values():
    ...

# 逐窗口结果与错误定位（error 给出失败原因与 expected_index）
for window in IsolatedReader("stream.bin").iter_windows():
    ...
```

### 测试与验收

- 单元/故障测试：`python3 -m unittest tests.test_codec -v`
- 验收基准：`python3 benchmarks/acceptance.py --samples 3000000 --window 4096`

设计细节、帧格式与指标实测见 [DESIGN.md](DESIGN.md)。
