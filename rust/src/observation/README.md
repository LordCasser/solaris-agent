# `observation/` — 只读观测与有界推送面（L5）

本目录位于 L5 观测层（父模块 [../observation.rs](../observation.rs)，crate 私有），严格位于 L4 `runtime/` 之上、L5 `session/` 之下（单向 `observation ← session ← server`）。负责将持久化记录投影为同步只读视图，并通过 `WatchHub` 实现 L4 [`crate::runtime::host::WatchEventSink`] 接收提交事件与流式增量，从而彻底隔离 L4 内核与 L5 观测。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../observation.rs](../observation.rs) | 父模块声明，聚合 `watch`、`views` 与 `usage` 子模块 |
| [watch.rs](watch.rs) | `WatchHub`（实现 `WatchEventSink`）、提交变更事件派生 `derive_commit_watch_events` 及每订阅者有界队列（128 条 / 1 MiB）异步 `WatchStream`（14 类事件族，溢出返回 `503 slow-observer(lastCommitSeq)`；经 `session::watch` 与 crate 根公开导出） |
| [views.rs](views.rs) | 纯同步只读投影：`project_tool_facts`、`project_tool_value`、`project_conversation_activity`、`project_last_response`、`project_context_budget`、`project_conversation_context_full`、`project_session_view` 与 `project_watch_snapshot` |
| [usage.rs](usage.rs) | 五维 Token 用量聚合门面，重导出 L1 [../records/attempt.rs](../records/attempt.rs) 中的纯扫描函数 `project_usage` |
