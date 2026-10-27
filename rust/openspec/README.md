# Rust OpenSpec

根 `openspec/` 定义三种 SDK 的共同功能与接口，这里定义 Rust 如何用本语言的类型、所有权和运行时承接它们。相同行为不复制到本目录，也不因本地规范而改变 HTTP 字段、停止顺序或恢复条件。

当前只有一个本地 capability：[native-runtime](specs/native-runtime/spec.md)。它覆盖 crate 装配、trait 边界、任务和提交的归属、JSON 映射以及可选依赖。实现说明见[架构](../docs/architecture.md)，验证入口见[开发指南](../docs/development.md)。

共享 capability：

| 根规格 | Rust 承接位置 |
|---|---|
| [multilanguage-sdk](../../openspec/specs/multilanguage-sdk/spec.md) | crate、示例、独立构建和逐语言验收 |
| [session-service](../../openspec/specs/session-service/spec.md) | `core`、`journal`、`http` |
| [generation-channel](../../openspec/specs/generation-channel/spec.md) | `config`、`core`、`protocol` |
| [workflow-channel](../../openspec/specs/workflow-channel/spec.md) | `Handler`、`WorkflowContext` |
| [interactive-channel](../../openspec/specs/interactive-channel/spec.md) | `core` 的 conversation、队列、观察与 `http` SSE |
| [loop-channel](../../openspec/specs/loop-channel/spec.md) | `core` 的 workflow、timer 与接纳提交 |
| [tool-conversations](../../openspec/specs/tool-conversations/spec.md) | `ToolHandler`、`history`、`protocol`、可选 `mcp` |
| [timeline-branches](../../openspec/specs/timeline-branches/spec.md) | `timeline`、`Records`、状态锁/阻塞提交、SDK 控制参数和 HTTP |

新增功能或改变可观察语义时，先修改根共享 change，逐语言列出实现与失败/恢复验证；Rust change 只记录该功能所需的本地实现决策。仅涉及 Rust 内部结构时，可在本地记录，不借此扩大共享功能范围。目标架构或债务不算已交付能力，历史归档验收不重写。

在 `rust/` 中验证本地规格：

```sh
openspec validate --all --strict --no-interactive
```

共享规格仍须在仓库根执行相同命令；两层验证互不替代。

本地债务分开跟踪：

- [share-record-snapshots](changes/archive/2026-10-26-share-record-snapshots/proposal.md)：已实现、审查并归档；不可变共享快照保留授权与提交边界。
- [isolate-blocking-storage](changes/archive/2026-10-26-isolate-blocking-storage/proposal.md)：阻塞存储隔离已实现、审查并归档。
- [type-core-records](changes/archive/2026-10-26-type-core-records/proposal.md)：模型 attempt 记录闭环已类型化、审查并归档；其他核心记录保持原 JSON。

current spec 只记录已实施边界；其他记录的未来类型化目标不表示已交付能力。

[Timeline 原生实现](changes/archive/2026-10-27-add-timeline-history-index/proposal.md)已完成实现、共同验收并归档，约束已合入 native-runtime。Arc 索引、提交所有权和实际 crate 消费证据见[开发记录](../docs/development.md)。

[D-J01 写集校验](changes/archive/2026-10-27-optimize-journal-candidate-validation/proposal.md)已实现、对抗审查及共同验收后归档。保留主 BTreeMap 首写成本和逐批完整 cold 校验，具体计数见语言 Journal 文档。

[D-J02 旧节点派生身份](changes/archive/2026-10-27-preserve-frozen-node-versions/proposal.md)已固定原 path/resources，通过三语言核对及实际 Journal 对抗验证后归档。[D-J03 已采用摘要记录的冻结](changes/archive/2026-10-27-freeze-adopted-compaction-records/proposal.md)和 [D-J04 turn 来源身份](changes/archive/2026-10-27-freeze-head-local-source-lookups/proposal.md)随后分别实现，通过 full/hot/cold、源码外 crate 消费及三语言核对后归档。当前没有 Rust 活动 change。
