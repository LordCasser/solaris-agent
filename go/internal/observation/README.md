# `internal/observation` — L5.0 只读观测视图、有界事件流与索引化分支查询层

本包位于 Solaris Go SDK 6 层无环 DAG 的 **L5.0**（`internal/observation`，`subRank = 0`），仅依赖标准库、L0（[errors/](../errors/README.md)、[util/](../util/README.md)）、L1（[records/](../records/README.md)）、L2（[storage/](../storage/README.md)）及 L4（[scheduler/](../runtime/scheduler/README.md)、[tools/](../runtime/tools/README.md)、[host/](../runtime/host/README.md)），**严格零导入 `internal/session` 与 `internal/server`**（由 [dag_test.go](../dag_test.go) 自动守卫）。

## 职责边界

- **有界事件流（`watch.go`）**：实现 `host.WatchEventSink` 的 `WatchHub` 与每订阅者独立有界环形队列 `WatchStream`（上限 `MaxWatchQueueItems = 128` 条与 `MaxWatchQueueBytes = 1 MiB` UTF-8 JSON 字节），覆盖全部 **18 事件族 / 19 个 `type` 判别值**（`snapshot`/`activity`、`delta`、`turn_started`/`turn_completed`/`turn_failed`/`turn_cancelled`、`conversation_state`、`conversation_binding`、`tool`、`usage`、`attempt_retry`、`tool_progress`、`interaction`、`task_board`、`compaction_started`、`compaction_settled`、`tools_changed`、`skills_changed`）。严守无环锁序 `SessionCore.mu -> WatchHub.mu -> ObserverEntry.mu -> Broadcaster.mu`（绝不在持锁期间回调 `SessionCore`）；提交事件严格按三阶段顺序交付（`earlyEvents` 含 `usage` 严先于终态 `turn_*` 与 `conversation_state`/`conversation_binding`），`tool` 仅对非内部标记且 `<= 4,096 B` 的内联参数附带 `rawArguments`，`tool_progress.summary` 按 Unicode 标量截断至 `<= 512` 字符；溢出清空未交付队列并返回 `*errors.ServiceError{Code: "slow-observer", Status: 503, Details: {"constraint": "observation", "lastCommitSeq": lastDeliveredSeq}}` 随后返回 `io.EOF`；提供 Go 1.24 原生 `Events(ctx) iter.Seq2[map[string]any, error]` 迭代器与幂等 `Close()`。
- **同步视图与读时投影（`views.go`）**：零历史 `pread` 投影 `BuildActivityView` / `BuildActivityViewForConversation` / `BuildWatchSnapshot`、`SessionView`（含透明 `metadata`、派生 `updatedAt`、`rootConversationId`、`foregroundConversationId`、`branchId`、`compatible` 与对话有效 `{ model, effort? }`）、无锁 11 字段 `InspectorSessionView`（省略 `implementation`）、容错 `SessionSummary`（`ok` / `unsupported_schema` / `corrupt`）、`ConversationsSummary`、`LastResponseFromJournal`，以及基于 L0 单一 15 码表 `errors.ModelRetryable(code)` 与 `errors.PublicDiagnostics` 的读时失败轮次投影 `ReadTimeTurnProjection`（绝不写盘）。
- **分支、轮次、消息、工具事实、产物溯源/切片与用量（`indexed_*.go`）**：全部基于 `*storage.Journal` 与 `SecondaryMetaIndex`，由活跃 `Session` 与无锁只读 `SessionInspector` 在活跃分支与任意冻结分支上共用：
  - `Branches`（零 `pread`，按 `(createdSeq ASC, branchId ASC)` 排序）、`TurnsInBranch`（缺省解析目标分支前景对话并执行读时 15 码投影）、`UsageQuery` 与 `ConfirmedSessionTokensLowerBound`（`usage-statistics@1.0.0`，冲突/畸形返 `503 corrupt-session`，超 `2^53 - 1` 返 `503 usage-overflow`）；
  - `QueryMessagesPage`（支持 `latest`/`before`/`after`/`around`、`MaxBytes` 1-item 保底、不透明/数字游标校验 `400 invalid-cursor` 与 `responseRef` 浅水合 `storage.ReadRequestResult`）与零正文 `pread` 的 `MessageSummaries`（默认 `200`/上限 `1000`，预览默认 `160`/上限 `512`，含原生 `role: "event"` 且零 `synthetic` 字段）；
  - `ToolFactsInBranch`、`ToolFactsByRefs`（上限 `256`、稳定去重）与 `ToolValueInBranch`（默认零 `artifacts/` 盘读，携带 `callId`/`argumentsBytes`/`argumentsArtifactRef`/`argumentsOversized`/`preparedArtifactRef`/`schedule`［仅 `delivered == true` 时输出］；`IncludeArguments: true` 按需验签水合 `<sha256>.json` 并保留 `false`/`0`/`""`/`{}` 等假值 `prepared`，篡改/软链返 `503 artifact-unavailable`）；
  - `ResolveArtifactSource`（零 `artifacts/` 盘读且零 `journal.jsonl` 正文 `pread`，按确定性 8 层优先级 `Tier 0 p1.` → `(a1) tool_evidence` → `(a2) tool_arguments` → `(a3) tool_prepared` → `(b) response_body` → `(c) tool_continuation` → `(d1) tool_image` → `(d2) message_image`［含 `role: "event"`］解析，自动排除内联 `<= 8 KiB` 图片、排队 `pending-directive` 图片与跨分支产物）与 `ReadArtifact`（默认 `1 MiB`/上限 `20 MiB`，**即使 `offset >= totalBytes` 亦先校验非软链与整文件 SHA-256** 后切片并附带 `Source`）。

## 文件说明

| 文件 | 功能说明 |
| --- | --- |
| [watch.go](watch.go) | `WatchHub`（实现 `host.WatchEventSink`）、有界环形队列 `WatchStream`（`Next`/`Events`/`Close`）、19 判别值常量、三阶段 `DeriveCommitWatchEvents` 与瞬态事件构造器 |
| [views.go](views.go) | `BuildActivityView` / `BuildWatchSnapshot`、`SessionView` / `BuildSessionView`、11 字段 `InspectorSessionView` / `BuildInspectorSessionView`、`SessionSummary`、`ConversationsSummary`、`LastResponseFromJournal` 与读时 15 码 `ReadTimeTurnProjection` |
| [indexed_branches.go](indexed_branches.go) | 分支/对话/附件目录共用解析、`BranchSummary` / `Branches`、`TurnsInBranch`、`UsageQuery` 与 `ConfirmedSessionTokensLowerBound` |
| [indexed_messages.go](indexed_messages.go) | `MessagesPageQuery` / `MessagesPageOptions` / `MessagesPage` / 游标编解码 / `QueryMessagesPage` 与零正文 `pread` 的 `MessageSummaries` |
| [indexed_tool_facts.go](indexed_tool_facts.go) | `ExtractCallID`、`BuildToolScheduleView`、`InspectCallArgumentsMeta`、`BuildToolFact`、`ToolFactsInBranch`、`ToolFactsByRefs` 与 `ToolValueInBranch` |
| [indexed_artifacts.go](indexed_artifacts.go) | 零盘读零 `pread` 8 层优先级 `ResolveArtifactSource` 与先验签后切片的 `ReadArtifact`（`ArtifactSource` / `ArtifactSlice`） |
| [observation_test.go](observation_test.go) | 覆盖 18 事件族与三阶段顺序、`slow-observer` 条数与字节双溢出、并发 `-race` 竞争、视图与 15 码读时投影、冻结/活跃分支拓扑与轮次、消息分页与游标/摘要、工具事实与参数水合篡改、8 层产物溯源与软链/篡改 `offset >= totalBytes` 拦截及 `usage-statistics@1.0.0` 的全量单元测试 |
