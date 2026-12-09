# 双代并行灰度插件运行环境

`plugin_runtime/` 提供一个支持**双代实现并行灰度**的插件运行时参考实现，
两批标记流量（`batch-a` / `batch-b`）可分别钉扎到不同实现代际。

## 架构

- `registry.py` — 代际注册表：多代际并存，状态机 `active → draining → removed`。
- `router.py` — 灰度路由器：标记流量按 tag 钉扎到指定代际；未标记流量走稳定默认代际；
  钉扎目标失效时原子回退到稳定代际。
- `types.py` — `RequestContext` 在准入时将请求**一次性绑定**到单一代际，不可改绑；
  响应携带代际戳并校验，违例即 `CrossGenerationError`（fail-closed）。
- `monitor.py` — 滑动窗口错误率监控（O(1) 摊销），默认阈值 0.1%、最小样本量门限，
  每轮 breach 只触发一次。
- `rollback.py` — 回退控制器：切断准入 → 排空在途请求 → 摘除代际，
  全程受 3 秒 deadline 约束；回退在后台线程执行，不阻塞请求路径。
- `runtime.py` — 运行时装配：路由、单代际执行、监控、自动回退。

## 需求映射

| 需求 | 机制 | 验证 |
| --- | --- | --- |
| 两批标记流量分别落在不同代际 | tag → 代际钉扎（`GrayRouter.pin`） | `test_two_batches_land_on_different_generations` |
| 每次响应来自单一代际 | 准入时一次性绑定 + 响应代际校验 | `test_context_cannot_be_rebound`、`test_response_from_wrong_generation_is_rejected` |
| 结果串代为零 | fail-closed：串代响应直接拒绝，不送达调用方 | `test_every_response_matches_its_routed_generation` |
| 灰度错误率 < 0.1% | 滑动窗口监控，阈值 0.001，达标即自动回退 | `test_breach_at_threshold_fires_once`、`test_failing_gray_generation_is_rolled_back` |
| 回退 3 秒内完成 | 回退全程 deadline 约束，异步线程执行 | `test_rollback_completes_within_3_seconds`、`test_rollback_drains_inflight_requests` |
| 灰度期吞吐 ≥ 基线 75% | 路由/监控 O(1) 开销，回退不阻塞请求路径 | `test_gray_routing_overhead_keeps_throughput_above_75_percent` |

## 运行测试

```bash
python3 -m unittest discover -s tests -v
```
