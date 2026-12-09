# 20261210

Repository initialized for 20261210.

## 主库接管在线运行模式

- 设计文档：`docs/primary-takeover-mode.md`（架构、零丢失写路径、状态机、QoS、灰度）
- 可运行仿真：`sim/`（虚拟时钟状态机 + S1–S6 自动断言），见 `sim/README.md`
- 测试：`python3 -m unittest discover`
