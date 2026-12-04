# Proposal: `v0.20.0`（Pre-1.0 公开 API 冻结、跨语言边界收口与结构重构专版）

## Why

`v0.19.0` 已落地 Schema v7 原生 `role: "event"`、委派专属轮、实时模型默认回落与 `subtree-close:<targetId>` 等核心运行时不变量，但在进入 `1.0.0` 长期兼容性承诺前，三语言公开表面仍存在五处高危命名歧义（`conversation.close()` 易与资源句柄 `close()` 混淆误杀持久子树、`postEvent()` 与 `WatchEvent`/`role: "event"` 三重重载、`session.resume()` 在 TS 与 Py/Rust 目标范围与返回值分歧、`maxActiveChildren` 易误导为活跃等待态、`ConversationHandle` 动词与 Rust `EffortOverride::Inherit` 语义不一致）、四项已取证的公开边界/行为分歧（Python `Session.journal` 与可变目录引用泄漏、宿主 `configure()` 丢弃 `applied` 状态、`idle` 排队折叠顺序跨语言分歧、`whenIdle()` 旁路范围偏差），以及若干超 1,500 行混合职责大文件与滞后的 `docs/manual/`、`docs/design/` 文档。本版本严守“零新功能、保持 `SESSION_SCHEMA_VERSION = 7` 与 `implementationHash` v7 兼容”原则，在 1.0 前一次性冻结全部公开契约并完成结构与文档收口。

## What Changes

1. **Pillar 1 · Pre-1.0 公开 API 冻结（5 项高危命名与动词收口，零旧名别名）**：
   - **`terminate()` vs `close()`**：将不可逆终结当前分支非根子树统一更名为 `conversations.terminate(id)`、`conv.terminate()` 与内置工具 `conversation_terminate`（同步更新 `RESERVED_TOOL_NAMES`、`COLLABORATION_TOOL_NAMES`、Segment 2 与 Layer 4a 提示词），彻底移除 TS `cancel({ closeConversation: true })`；`close()` 仅保留给可逆资源句柄（`AgentServer`、`Session`、`SessionInspector`、`SkillLoader`、`VolumeLock`）；合同明晰四动词边界（`close` / `cancel` / `terminate` / `deleteSession`）。
   - **`postToInbox()` / `post_to_inbox()`**：取代 `postEvent()` / `post_event()`（同步重命名公开选项/结果类型，保留既有投递回执字段 `delivery`/`woke`/`coalesced` 等，划清与 `WatchEvent` 及 `role: "event"` 边界）。
   - **`session.resume(id?)` 前台缺省 + `session.resumeAll()`**：三语言统一 `session.resume(id?)` 缺省仅作用于前台并返回 `{ conversationId, status: "resumed", turnId }` 或 `{ conversationId, status: "draining" }`（同步修复 TS 配额预检回退 `profile.limits.maxSessionTokens`）；新增整会话 `session.resumeAll()` / `resume_all()`，保留整批原子配额预检并返回逐目标回执数组（无目标时返回空数组 `[]`）。
   - **`maxActiveChildren` -> `maxOpenChildren`**：三语言 Profile 委派配置键与错误码统一更名为 `maxOpenChildren` 与 `409 max-open-children`（`details: { parentId, limit }`，同步补齐 Python 与 Rust `reparent` 缺失的 `limit`；保持内部 `implementationHash` v7 规范键兼容既有 v7 卷零 `409`）。
   - **`ConversationHandle` 统一 5 动词 + Rust `Unspecified`**：三语言 `ConversationHandle` 统一暴露 `submit`（与 `session.submit` 相同消息输入，TS 移除 `followUp()`，多行为交由 `directive('followUp', behaviors)`）、`steer`、`interrupt`、`directive`、`cancel`（补齐 Rust `steer`/`interrupt` 及 `Send` 守卫）；Rust `EffortOverride` 与 `MaxOutputTokensOverride` 的默认变体由 `Inherit` 统一更名为 `Unspecified`。
2. **Pillar 2 · 跨语言公开边界收口与 3 项冻结消费端黄金验收**：
   - 封紧 Python `Session._journal` 私有化（消除公有 `session.journal`/`session.records`）及 `AgentServer`/`Session` 只读目录副本隔离（修改返回值绝不影响活动代次）；
   - 统一三语言宿主 `conversations.configure()` / `handle.configure()` 返回结构化回执 `{ conversation, applied: "immediate" | "queued", model, effort?, maxOutputTokens? }`；
   - 统一三语言 `idle` 态排队配置折叠与排空遵循严格持久化 FIFO 顺序（修复 TS/Rust 二次按 `control` 重排）；
   - 统一三语言 `ConversationHandle.whenIdle()` 为 `session.whenIdle()` 按 `conversationId` 过滤的精确工作集合（含目标对话在途 `sideband`/`probe`）；
   - 收口三语言公开根导出卫生，并以 **3 项冻结消费端黄金用例**（单档位模型无默认出生不发 `effort`；后台专家暂停时无参 `resume()` 只作用于前台；取消 `persistent` 子对话后仍可 `submit()`、`terminate()` 后拒绝）作为跨语言发布硬门禁。
3. **Pillar 3 · 面向可维护性的边界解耦与大文件拆解（零行为回归，6 层严无环 DAG）**：
   - 三语言 `CompletionGate` Step ② 按 `(delegatorCid, turnId)` 索引化查询活跃/未见委派（O(本轮委派数)，零全历史 `delegation:*` 扫描与盘读）；
   - 分离 Python/Rust 输入校准策略与 L2 物理存储索引（将 `4096`/`2.5`/屏障与路由策略迁回 L4 `runtime/context/`）；
   - 三语言新增 L2 `llm/estimate` 协议感知输入 Token 估算派发（覆盖 `chat-completions` / `openai-responses` / `anthropic-messages`）；
   - 拆分 Python `runtime/collaboration/settlement.py` 通用分批提交与事件物化、将 Python `mcp_client`/`media` 盘 I/O 移出 L1、消除 TS `compaction.ts <-> types.ts` 局部类型环并归位错层声明、拆解三语言最重混合职责单体文件并保持 0 向上依赖、0 SCC 与叶子 `README.md` 同步。
4. **Pillar 4 · 全仓设计文档与内核参考手册刷新**：
   - 将 [docs/manual/](../../docs/manual/README.md) 全部 10 篇与 [docs/design/](../../docs/design/README.md) 全部滞后文档刷新至 `v0.20.0`（Schema v7 + Pre-1.0 冻结 API），清零过时旧术语，并与外部消费包实测导出名 100% 对齐。

## Impact

- Affected specs（8 项共同 Schema 递增 minor，其余 4 项 `context-compaction@0.4.0`、`human-interaction@0.1.0`、`timeline-branches@0.7.0`、`usage-statistics@0.4.0` 维持原版）：
  - `conversation-runtime`: `0.11.0 -> 0.12.0`
  - `conversation-delegation`: `0.11.0 -> 0.12.0`
  - `async-execution-engine`: `0.7.0 -> 0.8.0`
  - `session-service`: `0.16.0 -> 0.17.0`
  - `session-configuration`: `0.9.0 -> 0.10.0`
  - `tool-conversations`: `0.15.0 -> 0.16.0`
  - `model-catalog`: `0.11.0 -> 0.12.0`
  - `sideband-and-collaboration`: `0.5.0 -> 0.6.0`
- Storage & Compatibility: 沿用 `SESSION_SCHEMA_VERSION = 7` 与 `implementationHash` v7 不变（既有 `v0.19.0` v7 卷无缝打开，零 `409`）；TS 可丢弃派生索引版本由 `6` 递增至 `7`（新增委派轮次索引元数据，自动自愈重建），Python/Rust 维持 `9` 不变；零新增第三方依赖（Python `dependencies = []`，Rust `llm/` 零 `unsafe`）。
- Breaking Changes (`0.x.x` Pre-1.0 API Freeze): `conversations.close` / `conv.close` / `conversation_close` -> `terminate` / `conversation_terminate`；移除 TS `cancel({ closeConversation })` 与 `conv.followUp`；`postEvent` -> `postToInbox`；`session.resume()` 缺省仅前台并返回回执 + 新增 `resumeAll()`；`maxActiveChildren` / `max-active-children` -> `maxOpenChildren` / `max-open-children`；宿主 `configure()` 返回结构化回执 `{ conversation, applied, model, effort?, maxOutputTokens? }`；Rust `EffortOverride::Inherit` / `MaxOutputTokensOverride::Inherit` -> `Unspecified`；Python `session.journal`/`session.records` 私有化。
- Explicitly Deferred: `modelBindingHash` 线层同源指纹与能力字段分离（需 Schema/Descriptor v8，留待未来大版本评估）。
