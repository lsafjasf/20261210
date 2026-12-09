# 消费位置存储渐进接管

消费位置（committed offset）从旧群组存储渐进接管到新存储的参考实现与仿真验证。

- 设计文档：`docs/design.md`
- 参考实现：`src/`（`position_store` 新存储、`old_group` 旧群组、`coordinator` 接管协调、`consumer` 消费仿真）
- 验证测试：`tests/`（不变量 + SLO 仿真）

保障约束：位置只前进或停住、跳读为零、重复消费率 ≤ 0.01%、百万积压 10 分钟内恢复、
位置查询 p99 ≤ 100 ms、旧群组 15 分钟硬 TTL、新旧存储单写者互斥。

运行测试：

```
python3 -m unittest discover -s tests -v
```
