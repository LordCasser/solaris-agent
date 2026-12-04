# `observation/indexed/` — 分支感知索引化只读投影子模块（L5）

本目录从原单体 `indexed.rs` 内聚拆分为 6 个模块，基于 L2 `Journal` 的 `SecondaryMetaIndex` 与浅 `pread` 实现分支感知、零全表扫描的只读轨迹查询、工具事实水合、内容寻址附件验签切片及会话摘要投影。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [mod.rs](mod.rs) | 模块入口与聚合重导出，统一对外暴露 `types`、`messages`、`tool_facts`、`artifacts` 中的公开类型与投影函数，并向同层 [../watch.rs](../watch.rs) 提供工具调用元数据辅助 |
| [types.rs](types.rs) | 索引化观测公开类型定义：`MessagesPageQuery`/`MessagesPageOptions`/`MessagesPage`、`MessageSummariesOptions`/`MessageSummary`/`MessageSummaryPage`、`ToolFactsOptions`/`ToolFactsByRefsOptions`/`ToolFactsByRefsResult`、`BranchSummary`、`ArtifactSourceKind`/`ArtifactSource`、`ReadArtifactOptions`/`ArtifactKind`/`ArtifactSlice`、`InspectorSessionView`、`SessionSummaryStatus`/`SessionSummary` 与 15 码单一来源 `model_retryable(code)` |
| [messages.rs](messages.rs) | 分支/轮次/消息列表与分页投影：`project_branches`（按 `(createdSeq ASC, branchId ASC)` 排序）、`project_turns_in_branch`、`project_messages_page`（4 模式 + 紧凑 UTF-8 JSON `max_bytes` 无洞连续与单条保底，支持 `role: "event"`）、`project_message_summaries`（零正文 `pread`，含可选 `event` 字段）与 `project_last_response_from_journal` |
| [tool_facts.rs](tool_facts.rs) | 工具执行事实投影：`project_tool_facts_from_journal`、`project_tool_facts_by_refs`（上限 256 稳定去重；默认零 `artifacts/` 读盘附带 `callId`/`argumentsBytes`/`argumentsArtifactRef`/`argumentsOversized`/`preparedArtifactRef`/`schedule`，可选 `include_arguments: true` 经非符号链接 + 整文件 SHA-256 验签水合 `rawArguments` 与保留假值 `prepared`，损坏返 `503 artifact-unavailable`）与工具调用参数/调度视图辅助 |
| [artifacts.rs](artifacts.rs) | 附件来源归因与安全切片：`project_artifact_source`（零读盘确定性扫描含 `role: "event"` 图片引用）与 `project_read_artifact`（先非符号链接 + 整文件 SHA-256 验签再切片并附 `source: ArtifactSource`） |
| [tests.rs](tests.rs) | `#[cfg(test)]` 索引化观测单元测试套件 |
