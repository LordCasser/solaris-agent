# Pi Durable

先读[从宿主输入到执行结束](input-to-completion.md)：基于固定版本的真实官方示例，追踪输入、事务、调度、模型/工具、结果和恢复。该版本没有可套用的 TUI Enter 链；[经典 Pi CLI/TUI](../pi-coding-agent/input-to-completion.md)另行追踪，避免混写运行时。

## 核心运行机制（2026-10-16 补充）

| 文档 | 一句话定位 |
|---|---|
| [异步上下文压缩完整协议](context-and-compaction.md) | usage 锚点与估计、切分和工具配对、select/summarize/retry checkpoint、后台提交、stale 条件、并发 edit、失败和恢复。 |
| [运行时、状态所有权与控制通道](runtime-and-channels.md) | 端到端 run/工具执行、Agent 配置、Plan/Document/Task、权限边界、父子任务和消息提交。 |
| [跨项目运行机制对照](../../comparisons/runtime-mechanisms.md) | 与 Grow、DeepSeek Harness 区分异步函数、前台并行、持久任务及提交保证。 |
| [历史范围与引用提交](history-scope.json) | 固定快照及关键机制演进证据。 |

## 原有专题与原始材料

| 文档 | 一句话定位 |
|---|---|
| [提示词、扩展与运行契约](prompts-and-extensions.md) | 当前固定源码的组装/registry/hooks及Plan/Doc边界。 |
| [博客议题到实现的地图](blog-implementation-map.md) | 按博客主题定位源码与示例，说明版本差异。 |
| [原始讨论摘录](../../sources/discussions/pi-durable.md) | 用户追问、助手分析修正及读取缺口。 |
| [2026-10-12 Pi / Grow 完整报告](../../archive/reports/2026-10-12-pi-durable-grow-report.md) | 历史版本的Plan/Document/控制关系与可靠性分析。 |
| [代码组织与接口实例](../../comparisons/software-engineering/pi.md) | 与上述行为研究不同，聚焦模块和公开API。 |

注意：Pi coding-agent 的扩展与 Pi Durable 的扩展不是同一接口；Chord 也不是 Cordis。固定版本见[来源清单](../../sources/manifest.json)。
