# `observation/` — 只读观测与有界推送面（L5）

本目录位于 L5 观测层（父模块 [../observation.rs](../observation.rs)，crate 私有），严格位于 L4 `runtime/` 之上、L5 `session/` 之下（单向 `observation ← session ← server`）。负责将持久化记录投影为同步只读视图，并通过 `WatchHub` 实现 L4 [`crate::runtime::host::WatchEventSink`] 接收提交事件与流式增量，从而彻底隔离 L4 内核与 L5 观测。

## 子目录说明

- [indexed/](indexed/README.md)：分支感知索引化只读投影拆分模块（`mod.rs`、`types.rs`、`messages.rs`、`tool_facts.rs`、`artifacts.rs`、`tests.rs`）

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../observation.rs](../observation.rs) | 父模块声明，聚合 `indexed`、`views` 与 `watch` 子模块 |
| [views.rs](views.rs) | 纯同步只读投影：`project_conversation_activity`（附 `model`/`effort?` 与 `stagedEvents`）、`project_context_budget`（融合 L4 `runtime::context::selection::resolve_input_token_calibration_ratio`、L2 协议感知 `llm::estimate::estimate_input_tokens`、实时 `<unit_spine>` 负荷与纯内存 `resolve_binding_with_fallback` 有效模型解析及 `maxOutputTokens` 钳位）、`project_conversation_context_full`（`closedUnits` 输出 Schema v8 `unitRanges` 与可选 `summaryRanges`）、`project_session_view`（含最新 `metadata` 与派生 `updatedAt`）与 `project_watch_snapshot`（活动项补齐 `model`/`effort?`；无压缩或 `spine_max_bytes == 0` 热路径均消费 `Journal` 工作集与 `SecondaryMetaIndex`，不触发历史全表 `pread`）。上下文预算包含采样所见的延迟工具目录 |
| [watch.rs](watch.rs) | `WatchHub`（实现 `WatchEventSink`，按 19 槽观察者引用计数发布无锁 `AtomicU32` `active_type_mask` 快路径并在 `emit` 过滤后再计算序列化字节与加观察者锁）、`WATCH_EVENT_TYPES`（规范 19 类判别值）、两级有界队列配置常量与结构体（`WatchServerOptions` / `WatchOptions` / `DEFAULT_WATCH_QUEUE_*` / `MIN_WATCH_QUEUE_*` / `MAX_CONFIGURED_WATCH_QUEUE_*`，保留 `MAX_WATCH_QUEUE_*`）、可选无损按对话流因果屏障 `delta` 合并（O(1) `head_seq` + `pending_delta_by_conv` 映射、先于 `max_queue_items` 判定、改前 O(len(new_text)) UTF-8 JSON 字节增量校验、`String::push_str` 原地拼接、同对话非合并/会话级事件/出队清除屏障）、提交变更事件派生 `derive_commit_watch_events`（含增强 `tool`、严格先于终态 `turn_*` 的 `usage`、`conversation_binding` 与 `turn_failed` 顶层 `details`）及每订阅者有界队列异步 `WatchStream`（默认 128 条 / 1 MiB，硬范围 `[1, 16_384]` 条 / `[1 KiB, 64 MiB]`，首帧允许时无条件入队 `snapshot`、统一 `lastCommitSeq` 初始 `0` 仅随已交付帧推进、溢出返回 `503 slow-observer(lastCommitSeq)`；经 `session::watch`、`session`、`server` 与 crate 根公开导出） |
