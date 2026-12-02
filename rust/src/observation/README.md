# `observation/` — 只读观测与有界推送面（L5）

本目录位于 L5 观测层（父模块 [../observation.rs](../observation.rs)，crate 私有），严格位于 L4 `runtime/` 之上、L5 `session/` 之下（单向 `observation ← session ← server`）。负责将持久化记录投影为同步只读视图，并通过 `WatchHub` 实现 L4 [`crate::runtime::host::WatchEventSink`] 接收提交事件与流式增量，从而彻底隔离 L4 内核与 L5 观测。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../observation.rs](../observation.rs) | 父模块声明，聚合 `indexed`、`views` 与 `watch` 子模块 |
| [indexed.rs](indexed.rs) | 面向 `Journal` `SecondaryMetaIndex` 与浅 `pread` 的分支感知索引化读路径与公开类型：`MessagesPageQuery`/`MessagesPageOptions`/`MessagesPage`（4 模式 + 紧凑 UTF-8 JSON `max_bytes` 无洞连续与单条保底）、`ToolFactsByRefsOptions`/`ToolFactsByRefsResult`（上限 256 稳定去重与 `503 artifact-unavailable`）、`MessageSummariesOptions`/`MessageSummary`/`MessageSummaryPage`（热索引零正文 `pread`）、`BranchSummary`（零正文 `pread` 按 `(createdSeq ASC, branchId ASC)` 排序）、`ReadArtifactOptions`/`ArtifactKind`/`ArtifactSlice`（分支归属与先验签/防符号链接再切片的 6 类产物分片读取）、11 字段 `InspectorSessionView`、`SessionSummaryStatus`/`SessionSummary`、`project_branches`/`project_turns_in_branch`/`project_tool_facts_from_journal`/`project_read_artifact`/`project_last_response_from_journal` |
| [views.rs](views.rs) | 纯同步只读投影：`project_conversation_activity`、`project_context_budget`、`project_conversation_context_full`、`project_session_view`（含最新 `metadata` 与派生 `updatedAt`）与 `project_watch_snapshot`（热路径均消费 `Journal` 工作集与 `SecondaryMetaIndex`，不触发历史全表 `pread`） |
| [watch.rs](watch.rs) | `WatchHub`（实现 `WatchEventSink`）、提交变更事件派生 `derive_commit_watch_events` 及每订阅者有界队列（128 条 / 1 MiB）异步 `WatchStream`（15 类事件族，含 `skills_changed`，溢出返回 `503 slow-observer(lastCommitSeq)`；经 `session::watch` 与 crate 根公开导出） |
