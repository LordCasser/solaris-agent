# 架构演进 v0.5.0：内置三协议与多模态图片块、统一 WatchStream、宿主 Inbox 事件投递及运行时加固

## Why

在 `0.4.0` 完成 Layers 1–5 统一 `Conversation` 异步运行时之后，下游全功能宿主（如 `grow v3.0`）在接入多厂商前沿模型、运行跨轮后台监听/周期任务与构建高响应交互体验时，暴露出以下必须由 SDK 核心保障一致性的通用基元缺口：

1. **多协议与多模态不变量无法在宿主层绕开 SDK 模拟**：`0.4.0` 硬限制 `provider.type == "chat-completions"`，消息记录与 `Directive` / 工具回执投影仅支持纯文本与推理块。要在保持冻结请求落盘、`sideband` 远端 Prefix KV Cache 100% 命中、`synthetic: true` 成对工具记录合法性、五维总量 Token 统计与 `> 8 KiB` 内容寻址附件原子落盘的前提下原生接入 OpenAI Responses 与 Anthropic Messages 并承载图片（`image` block），必须在模型目录、线协议层与持久记录层正交建模；同时历史推理块的不透明签名（`signature` / `redactedData` / `encryptedContent`）必须严格绑定来源 `(provider, model)`，防止同协议跨模型/跨网关热切触发上游 HTTP 400 `Invalid signature`。
2. **三语言 `WatchStream` 事件集与慢消费恢复行为失配**：`0.4.0` 重构后 TypeScript、Rust、Python 的 `watch` 流事件种类不一致，Rust 静默吞掉 `RecvError::Lagged`、Python 满队静默丢弃队首，且 `ToolContext.report_progress` 仅对后台工具开放而未连通观察流。
3. **非人类外部异步事件的无污染汇合与子对话隔离元数据缺口**：宿主层的 `Monitor` 监听流、常驻服务退出告警、`/loop` 周期触发与 `Goal` 空闲探针属于非人类异步事件，严禁伪造 `role: "user"` 消息（否则会污染历史、误解冻 `Paused` 或取消正在等待的 `ask_user`），需要直接复用 Layer 3 持久化 `Inbox` + `BoundaryCommit` 单一漏斗的宿主侧事件投递入口 `post_event`（支持 `coalesceKey` 原地合并防雪崩与三态 `wake` 策略）；同时宿主侧 `Conversation` 创建需支持只读 `metadata` 透传至 `ToolContext`（LLM `conversation_spawn` 严禁写入 `metadata` 并自动只读继承父对话宿主 `metadata`），供宿主绑定 `worktree` / `cwd` 等隔离上下文而不耦合业务逻辑。
4. **跨语言预算自省、压缩紧凑输出预算与卷锁句柄隔离加固**：Rust/Python 需补齐实时 `context()` / `context_budget()` 快照与 `Directive` 的 `allowAskUser` 槽；三语言统一 `compact({ focus?, model? })`，并为 `compaction` `sideband` 夹取独立紧凑 `maxOutputTokens`（`<= 4096`）及明确 `scope: "replaced_history_only"` 摘要范围锚定；数据卷锁 `.solaris-agent.lock` 显式保证 `CLOEXEC` 子进程不继承且 `server.close()` 完整排空后释放锁。

与此同时，经独立架构审查，本地多会话目录索引与单会话独立卷（方案 3A）、TUI 本地未提交排队缓冲（`QueuePane`）、基于静止卷克隆 + `rewind` 的跨会话 `/fork`、周期表达式定时器以及宿主进程级长驻 MCP 连接池均明确归属宿主层自担；此前讨论的同步阻塞时代 `background_tool` 手动转后台原语因与五轨异步 `ToolScheduler` 重叠已予以撤回，保持状态机零冗余。

## What Changes

- **内置三模型线协议与跨模型签名来源绑定（`model-catalog@0.4.0`）**：
  - `provider.type` 扩展支持 `"chat-completions" | "openai-responses" | "anthropic-messages"`（缺省 `"chat-completions"`）。
  - 无状态 `openai-responses` 适配器（`"store": false`，禁用 `previous_response_id`），支持 `sideband` 保留 `tools` + `tool_choice: "none"` 及五维 `Usage` 归一化。
  - `anthropic-messages` 适配器，自动管理最多 4 个 `cache_control: { type: "ephemeral" }` 前缀断点，按档位或 `ProviderModel.thinkingBudgets` 映射 `thinking.budget_tokens`，并将 `input_tokens + cache_read_input_tokens + cache_creation_input_tokens` 归一化为 Solaris 总输入 `input`。
  - 落盘 assistant 消息绑定来源 `providerId/modelId`；仅当历史推理块的来源模型与当前目标 `providerId/modelId` 完全一致时才回传不透明 `signature` / `redactedData` / `encryptedContent`，跨模型或跨网关热切时自动剥离不透明签名防 HTTP 400。
- **多模态图片内容块与内容寻址附件（`model-catalog@0.4.0`、`session-service@0.5.0`、`tool-conversations@0.5.0`）**：
  - `ProviderModel` 新增可选 `inputModalities?: ("text" | "image")[]`（缺省 `["text"]`）。
  - 支持 `image/png`、`image/jpeg`、`image/webp`、`image/gif` 四种受检 MIME、单图 `20 MiB` 硬上限、拒绝外链 URL 直传；原始字节 `> 8 KiB` 先原子落盘 `<session>.artifacts/<sha256>.bin` 后再提交 JSONL 引用。
  - `Directive` 的 `message` 行为支持多模态图文块数组，领域工具新增可选 `to_model_parts` 多模态回执投影；输入预算估算采用视觉瓦片规则；当次提交图片对纯文本模型立即以 `400 modality-not-supported` 预检拒绝，历史含图对话中途切至纯文本模型时在出站协议层无损降级为结构化文本占位符。
- **三语言统一 `WatchStream` 事件契约与 `503 slow-observer` 恢复 + 卷锁 `CLOEXEC` 加固（`session-service@0.5.0`、`tool-conversations@0.5.0`）**：
  - 统一发出 `snapshot`、`delta`、`turn_started`、`turn_completed`、`turn_failed`、`turn_cancelled`、`conversation_state`、`tool`、`tool_progress`（向全体领域工具开放 `ToolContext.report_progress`，512 字符截断，零日志膨胀）、`interaction`、`compaction_started` 与 `compaction_settled`。
  - 观察流采用有界缓冲（最多 128 条或 1 MiB），落后溢出时清空未交付缓冲并以 `503 slow-observer`（携带 `details: { constraint: "observation", lastCommitSeq }`）显式结流；数据卷锁 `.solaris-agent.lock` 保证 `CLOEXEC` 语义并在 `server.close()` 排空全部调度器、后台任务与压缩器后释放。
- **宿主异步事件投递 `post_event` 与对话隔离 `metadata`（`conversation-runtime@0.2.0`、`async-execution-engine@0.2.0`、`conversation-delegation@0.4.0`）**：
  - 宿主权威入口 `CreateConversationOptions`、`CreateSessionOptions` 支持可选 JSON 对象 `metadata`，持久化于 `conv:<id>` 并在 `ToolContext.conversationMetadata` 只读暴露；内置 LLM 工具 `conversation_spawn` 严禁暴露 `metadata` 参数并默认只读继承父对话绑定的宿主 `metadata`。
  - `Session` 与 `ConversationHandle` 新增 `postEvent` / `post_event({ source, content, data?, artifactRefs?, coalesceKey?, requestId?, wake?: "always" | "if_active" | "never" })`：校验同会话 `artifactRefs` 可达性，复用持久化 `Inbox` 物化为 `synthetic: true` 成对记录（零伪造 `role: "user"`），支持同 `coalesceKey` 未交付记录原地合并（`wake` 单调升级）、严格保护 `Paused` 与在途 `ask_user` 不被误取消，`wake: "never"` 不误唤醒 `conversation_observe(wait=true)`，并对已关闭对话返回 `409 target-closed`。
- **实时预算自省、`allowAskUser` 槽与压缩紧凑预算锚定（`async-execution-engine@0.2.0`、`context-compaction@0.2.0`）**：
  - Rust 与 Python 补齐实时 `context()` / `context_budget()` 窗口预算快照及受 `Profile` 上限约束的单调 `Directive` `allowAskUser` 行为槽；
  - 三语言统一 `compact({ focus?, model? })`（支持 `focus` 抢占在途无焦点后台软水位压缩并保证 `compaction_started`/`compaction_settled` 成对），`purpose == "compaction"` 默认夹取紧凑输出上限 `min(4096, model.maxOutputTokens)`，且 `compacted_context_anchor` 回执显式声明 `scope: "replaced_history_only"`。

## Predecessor Changes

- **前置基线**：`0.4.0` Layers 1–5 统一 `Conversation` 运行时归档（`2026-11-28-layer-1-conversation-core` 至 `2026-11-28-layer-5-hitl-interaction-channel`）。

## Impact

- **版本与共同 Schema**：整体版本与 TypeScript、Python、Rust 包版本同步升至 **`0.5.0`**；`conversation-runtime` 升至 `0.2.0`，`async-execution-engine` 升至 `0.2.0`，`context-compaction` 升至 `0.2.0`，`session-service` 升至 `0.5.0`，`tool-conversations` 升至 `0.5.0`，`model-catalog` 升至 `0.4.0`，`conversation-delegation` 升至 `0.4.0`（其余 5 项共同 Schema 保持不变）。
- **破坏性变更说明（`0.x` 允许范围）**：Rust `WatchStream::next(&mut self)` 返回类型由 `Option<Value>` 升级为 `Option<Result<Value>>` 以显式承载 `503 slow-observer(lastCommitSeq)`；`Session::compact` / `ConversationHandle::compact` 接收可选 `CompactOptions`。
