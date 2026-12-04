# `observation/` — 只读观测与有界推送面（L5）

本目录位于 L5 观测层（父模块 [../observation.rs](../observation.rs)，crate 私有），严格位于 L4 `runtime/` 之上、L5 `session/` 之下（单向 `observation ← session ← server`）。负责将持久化记录投影为同步只读视图，并通过 `WatchHub` 实现 L4 [`crate::runtime::host::WatchEventSink`] 接收提交事件与流式增量，从而彻底隔离 L4 内核与 L5 观测。

## 子目录说明

- [indexed/](indexed/README.md)：分支感知索引化只读投影拆分模块（`mod.rs`、`types.rs`、`messages.rs`、`tool_facts.rs`、`artifacts.rs`、`tests.rs`）

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../observation.rs](../observation.rs) | 父模块声明，聚合 `indexed`、`views` 与 `watch` 子模块 |
| [views.rs](views.rs) | 纯同步只读投影：`project_conversation_activity`（附 `model`/`effort?` 与 `stagedEvents`）、`project_context_budget`（融合 L4 `runtime::context::selection::resolve_input_token_calibration_ratio`、L2 协议感知 `llm::estimate::estimate_input_tokens` 与纯内存 `resolve_binding_with_fallback` 有效模型解析及 `maxOutputTokens` 钳位）、`project_conversation_context_full`、`project_session_view`（含最新 `metadata` 与派生 `updatedAt`）与 `project_watch_snapshot`（活动项补齐 `model`/`effort?`；热路径均消费 `Journal` 工作集与 `SecondaryMetaIndex`，不触发历史全表 `pread`） |
| [watch.rs](watch.rs) | `WatchHub`（实现 `WatchEventSink`）、提交变更事件派生 `derive_commit_watch_events`（含增强 `tool` 事件、位于 `early_events` 严格先于终态 `turn_*` 的第 16 类事件 `type: "usage"`［严格覆盖 `succeeded \| failed \| cancelled` 3 类尝试终态］、按有效绑定三元组比较生成 ASCII 排序 `changedFields` 并在触发策略回退时携带 `fallbackReason` 的第 18 类事件 `type: "conversation_binding"`［`closed` 对话绝不发射］、`turn_failed` 顶层 `details` 与 `error.details` 双保留）及每订阅者有界队列（128 条 / 1 MiB）异步 `WatchStream`（18 类事件族；溢出返回 `503 slow-observer(lastCommitSeq)`；经 `session::watch` 与 crate 根公开导出） |
