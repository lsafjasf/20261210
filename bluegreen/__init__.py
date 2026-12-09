"""有状态服务蓝绿在线交接原型。

模块划分：
- ownership: 所有权状态机与单调递增的围栏令牌（fencing token）
- resources: 带围栏的共享资源与会话、任务、定时唤醒注册表
- service: 实例、客户端与交接控制器
- simulation: 指标采集与端到端场景
"""

__all__ = ["ownership", "resources", "service", "simulation"]
