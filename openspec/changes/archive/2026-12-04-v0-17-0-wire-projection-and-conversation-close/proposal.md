# Change: v0.17.0 全三协议合成消息线层投影、内置 `conversation_close` 与收敛式子树关闭

## Why

1. **压缩后与 Layer 7 尾通知触发上游 HTTP 400**：长会话压缩产生 `compacted_context_anchor`（`synthetic: true` 工具对）或尾部存在 Layer 7 通知时，`chat-completions` 与 `anthropic-messages` 仍输出未声明 `tool_calls`/`tool_use`、伪造 `reasoning_content: ""` 或误判 `last_real_user_idx`，且 `openai-responses` 在仅推理截断时可能输出孤立 `encrypted_content` 推理项。
2. **持久化子对话缺乏槽位回收原语与关闭并发竞态**：`conversation_cancel` 使 `persistent` 子对话留在 `idle` 持续占用 `maxActiveChildren`；既有 `conversations.close` 在 TS 缺失、Python 仅单节点、Rust 早期实现与最新补丁存在锁外 `start_turn` 复活、漏结 `pending` `attempt:*`、取消后排空、游离审批写回与提交后非取消安全清理等 P0 竞态。
3. **`target-closed` 观测与回执不透明**：`conversation_observe`/`conversation_spawn` 缺少 `acceptsSend`/`closedAt`，协作工具调度层丢弃 `err.details` 导致模型仅见裸 `target-closed` 而反复重试。

## What Changes

本次为跨语言共同能力与安全契约升级（整体与三语言包统一升至 **`0.17.0`**，沿用 `SESSION_SCHEMA_VERSION = 6`、既有派生 `INDEX_VERSION`、`implementationHash` v6 零漂移、零新增第三方依赖、Rust `llm/` 零 `unsafe`）：

1. **全三协议 L2 合成工具对与 Layer 7 通知线层投影（`model-catalog@0.9.0`、`sideband-and-collaboration@0.3.0`）**：
   - 保持持久 `journal.jsonl` 成对 `synthetic: true` 存储模型不变；三内置协议共用单一 L2 投影辅助模块（消除 ~250 行重复逻辑），统一剥离尾部 Layer 7 通知并将全部 `synthetic: true` 工具对投影为 `user` 消息（`compacted_context_anchor` 原文、其余 `<runtime_event name="...">` + 有效多模态图片）；
   - 修复 `synthetic_calls` 残留 ID 劫持真实 `role: "tool"` 回执、Anthropic `last_pure_user_idx`（非空且零 `tool_result` 块）与连续助手合并剥离中段 `thinking`、OpenAI Responses `summary` 与 `content` 双分支孤立 `encrypted_content` 守卫、`chat-completions` 连续 `assistant` 合并及三语言 `estimateInputTokens` 齐平。
2. **第 6 个内置跨对话工具 `conversation_close`、收敛式子树关闭与根存活不变量（`conversation-delegation@0.9.0`、`conversation-runtime@0.9.0`、`tool-conversations@0.13.0`）**：
   - 新增保留内置工具 `conversation_close(targetId)`（`RESERVED_TOOL_NAMES`、`additionalProperties: false`、非法参数统一 `400 invalid-arguments`、返回 `{ conversationId, lifecycle: "closed", closedAt, closedSubtreeCount, alreadyClosed }`，其中 `alreadyClosed === (closedSubtreeCount === 0)`）；
   - `conversation_spawn` 保持按 `can_spawn` 挂载，`conversation_cancel` 与 `conversation_close` 按**单调粘性 `can_spawn || has_any_descendants`** 挂载（叶节点零暴露、防 `reparent`/`updateSurface` 困死活子对话、不击穿 Prefix KV Cache）；
   - 确立 **Session 根对话存活不变量**：三语言统一读取 `session:meta.rootConversationId`（绝不硬编码 `"main"`，保留未来切换根对话的架构边界），`Session.conversations().close(rootId)` 一律以 `409 cannot-close-root` 拒绝；任意关闭路径（含 `ephemeral` 自动关闭）若关闭了当前 `foregroundConversationId` 均原子回退至 `rootConversationId`；
   - 三语言齐平收敛式子树关闭 `Session.conversations().close(id)` / `ConversationHandle.close()`（补齐 TS、升级 Python、清零 Rust 全部 5 P0 / 8 P1）：内存 `closingConversations` 关闭屏障、全子树（含已关闭节点）驱动/压缩静默、原子结算（含 `pending` `turn|compaction|recall` `attempt:*` 与排队 `inbox:*`）、全写路径 `closed` 守卫、取消安全的全子树后台任务（含 detached）清理、`ephemeral` 自动关闭同步清 detached 后台任务，以及 `conversation_cancel` 原子后代校验与穿透已关闭节点子树遍历。
3. **`acceptsSend`/`closedAt` 与纯结构化协作错误回执**：
   - `conversation_observe` 新增 `acceptsSend` 与可选 `closedAt`，`conversation_spawn` 新增 `acceptsSend`；
   - `target-closed` `details` 仅携带纯结构化字段 `{ conversationId, retention, canAsk: true, closedAt? }`（无 `details.hint`，宿主 `conversations().create()` 不泄露模型工具名）；协作工具调度层按调用方能力生成精简无重复 `error.message` 并保留有界脱敏 `details`（超限时优先截断 `message` 而保 `details`）。
4. **Rust 专属 `reqwest` TLS feature 解耦修补（非跨语言合同）**：
   - 将 `rustls-no-provider` 从 `rust/Cargo.toml` 基础依赖移至显式 opt-in feature `rustls-no-provider = ["reqwest/rustls-no-provider"]`（`default = ["default-tls"]`），消除 `--no-default-features` 运行期 panic 并同步文档。

## Impact

- Affected root specs:
  - `openspec/specs/model-catalog/spec.md` (`0.8.0` -> `0.9.0`)
  - `openspec/specs/sideband-and-collaboration/spec.md` (`0.2.0` -> `0.3.0`)
  - `openspec/specs/conversation-delegation/spec.md` (`0.8.0` -> `0.9.0`)
  - `openspec/specs/conversation-runtime/spec.md` (`0.8.0` -> `0.9.0`)
  - `openspec/specs/tool-conversations/spec.md` (`0.12.0` -> `0.13.0`)
- Affected languages: Rust（修复既有 `09a0af6c` / `ed42d6fc` / `b1306cf6` / `86bff9e9` 全部 P0/P1/P2 并统一命名与去重）、TypeScript、Python 三语言全量齐平至 `0.17.0`。
