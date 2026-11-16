# Grow

先读[从 TUI 输入到最终完成](input-to-completion.md)：从 Enter 的真实 handler 追踪输入分流、ACP/队列、模型 wire/stream、ReadFile 执行、工具回环、TUI 回流和持久化。下面专题解释沿途机制，不替代这条主线。

## 核心运行机制（2026-10-16 补充）

按一次请求的执行链阅读，而非仅按插件目录阅读：

| 顺序 | 文档 | 一句话定位 |
|---|---|---|
| 1 | [运行控制、Behavior / Role 与 Sideband](control-and-sideband.md) | QueuePrompt 到持久化的主线；角色与行为分层；Control 的 Step/Turn 生效边界；Sideband 冻结输入、预算、禁工具、输出契约、账本及恢复。 |
| 2 | [上下文计量与异步压缩](context-and-compaction.md) | 完整请求预算、预裁剪、摘要输入、后台快照、结果校验、尾部合并、失败取消及持久化。 |
| 3 | [权限体系、主从控制与通信](authority-and-channels.md) | 能力 ceiling、执行准入、一次性 permit、子任务权限和消息路由、ACP 与内部通信的边界。 |

- 三篇共同回答“谁拥有状态、何时冻结、在哪提交、失败之后还剩什么事实”。
- 代码与测试断言均固定到 `0a0dd07cd3aa35d39365ae971df8f9b316185c9d`；关键机制同时追溯实际 commit diff。
- 测试只做静态核读，不表示本轮已运行。

## 提示词、插件与历史材料

| 文档 | 一句话定位 |
|---|---|
| [提示词与插件机制](prompts-and-plugins.md) | 稳定/可变提示词层、插件发现、信任、刷新与已有OpenSpec状态。 |
| [代码组织与接口实例](../../comparisons/software-engineering/grow.md) | Rust crate、定义/运行时边界和工具接线。 |
| [2026-10-12 Pi / Grow 完整对照](../../archive/reports/2026-10-12-pi-durable-grow-report.md) | 固定历史快照，不表示当前全部能力。 |
| [resume-from-working-state：现场与历史分离](resume-working-state.md) | 2026-11-13，固定 `cc9ee17a1`：退出/冷恢复成本与历史长度解耦的落地分片、实测数字、未完成反例，及对 Solaris journal 持久化索引（冷开尾部重放）的映射建议。 |

这些是 Grow 的实现记录，不自动转化成 Solaris 的需求或选型。

- 跨项目阅读：[运行机制对照](../../comparisons/runtime-mechanisms.md)，尤其比较 Grow 与 Pi Durable 异步压缩的不同一致性检查。
- [历史范围与引用提交](history-scope.json)记录可复核的研究范围。
