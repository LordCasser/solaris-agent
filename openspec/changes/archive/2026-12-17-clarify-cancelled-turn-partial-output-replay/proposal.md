## Why

下游交互式终端与 Web 宿主（如 Grow TUI / Minimal）在消费 Solaris `WatchStream` 与只读历史轨迹接口（`messagesPage` / `messageSummaries` / `turns()` / `inspectSession`）时，观察到**流式采样中途取消（mid-stream `cancel`）后的实时视图与重开历史回放不一致**：

1. **实时会话期间**：模型在 `Sampling` 相位已通过 `WatchStream` 吐出若干 `delta`（含 `reasoning` 与 `text` 片段），用户发起 `directive("cancel", ...)`（或 `conversations.terminate()` 终止活跃流式子对话）后，当前轮次 `turn:<cid>:<turnId>` 结算为 `status: "cancelled"` 并向观察流发出 `turn_cancelled`。宿主终端界面保留用户已读到的半截流式输出与 `[Turn cancelled]` 终态提示。
2. **会话重开、恢复或分页回放期间（`--resume` / 新标签页重开 / `inspectSession` / 导出）**：此前未完成采样步的 `delta` 仅存于瞬态内存，取消落盘时 `turn:<cid>:<turnId>` 仅保存 `{ status: "cancelled", error: { code: "cancelled" } }`，用户在取消前亲眼看到的大段已生成内容在重开后完全消失。
3. **单一真相源约束**：下游宿主不应在 `journal.jsonl` 之外自行维护影子消息副本，否则会破坏 `rewind`、`forkSession`、`inspectSession` 与多端重开的一致性；同时，SDK 也绝不能以污染后续模型上下文或破坏协议完整性的方式把未完成残片硬塞进 `conv:<cid>:msg:*`。

## What Changes

经架构评审，本变更选定并收敛为 **Option B（`TurnRecord` 承载方案）：面向轨迹回放的受限取消部分输出（`TurnRecord.partialOutput`）**，在 **`1.5.0`** 中以完全向后兼容的 `1.x` 次版本同步落地于 TypeScript、Python、Rust、Go 四语言 SDK（升级 **`async-execution-engine@1.2.0`** 与 **`session-service@1.4.0`**，沿用 `SESSION_SCHEMA_VERSION = 7` 与 `implementationHash` v7，现有 `1.0.0`–`1.4.0` 数据卷零迁移）：

- **职责归属清晰（零上下文污染、零消息层侵入）**：
  - `conv:<cid>:msg:*` 严格保持为**模型可见规范历史**（不新增假消息角色、不破坏 12 类 `role: "event"` 全量投影不变量、不改动三协议 `llm/projection`、`estimateInputTokens`、`CompactionView` / `ContextUnit` / `recall_context`、`SecondaryMetaIndex` 编码或 `delegation_settled`）；
  - 已取消流式输出直接作为可选结构化字段 **`partialOutput?: TurnPartialOutput`** 落盘于该轮次自身的 **`conv:<cid>:turn:<turnId>`**（`TurnRecord`）中，严格仅供展示回放与审计导出，绝不进入下一轮 LLM 提示词或压缩摘要。
- **确定性采集、严格去元与防 `413` 有界截断**：
  - 仅在主轮次 `Sampling` 相位被显式 `cancel`（或活跃流式期间被 `terminate`）中止、且当前最后一次尝试已产出至少 1 字节非空 `text` 或 `reasoning` `delta` 时持久化 `partialOutput`；
  - 严格隔离重试作废草稿（`attempt_retry(hadDelta: true)` 退避期间或新尝试尚未吐出 `delta` 时取消不残留旧尝试文本）、`interrupt` 中止、纯 `tool_call` 参数流、旁路/压缩流及崩溃恢复 `recover()`；
  - 仅保留纯文本 `{ type: "text" | "reasoning", text }` 块（剥离全部线层 `signature`/`encryptedContent`/`redactedData`/`reasoningId`/`reasoningFormat`/`reasoningSummary` 与 `tool_use` 残片），同时提供 `text`（全部 `text` 块拼接）、`requestRef`、`attempt`、`afterMessageIndex`（0-based 物理 `StoredMessage.index` 锚点，无消息时为 `null`，支持任意 `messagesPage` 分页模式下 O(1) 精准定位渲染）与 `truncated`；
  - 流式采集期即按 `serializedInnerJsonBytes` 对 `text`（`<= 65,536 B`）与 `reasoning`（`<= 32,768 B`）分别独立设硬上限并限最多 `64` 块（防止长思考挤掉正文、防止单次取消批次越过 `512 KiB`/`1 MiB` 触发 `413 record-too-large`、防止长流内存无限增长），任一类型超限后立即锁定该类型截断保持严格前缀单调性。
- **全观测面与时间线分支天然一致**：
  - `Session.turns()`、`ConversationHandle.turns()` 与无锁 `SessionInspector.turns()`（含 `branchId` 分支查询）统一深克隆返回 `status === "cancelled"` 轮次上的可选 `partialOutput`（不存在时省略）；
  - `rewind` 回退到取消轮之前自动排除该 `TurnRecord`；`forkSession` 自动内联复制（零外部产物文件与零孤儿回收负担）；`WatchEvent(turn_cancelled)` 保持轻量不变（避免向紧缓冲订阅者重复推送大正文引发 `503 slow-observer`）。

## Impact

- **受影响的根共同规格**：
  - [async-execution-engine@1.2.0](../../specs/async-execution-engine/spec.md)（新增取消轮次部分输出采集与落盘契约）；
  - [session-service@1.4.0](../../specs/session-service/spec.md)（新增 `turns()` `partialOutput` 投影与分支/压缩/回放隔离契约）。
- **向后兼容性（`1.x` 完全兼容扩展）**：
  - 零破坏性变更；`SESSION_SCHEMA_VERSION = 7`、`implementationHash` v7、既有 `1.0.0`–`1.4.0` 会话数据卷、既有 `MessageRole`（5 项）、`RUNTIME_EVENT_KINDS`（12 项）、`WatchEvent`（19 项）与无 `partialOutput` 的已取消轮次返回形态保持 100% 兼容。
- **四语言同步交付**：TypeScript、Python、Rust、Go（含 `go/mcp`）同步升级至 **`1.5.0`** 并补齐完整单元测试、端到端对抗测试、源码外消费校验与文档同步。
