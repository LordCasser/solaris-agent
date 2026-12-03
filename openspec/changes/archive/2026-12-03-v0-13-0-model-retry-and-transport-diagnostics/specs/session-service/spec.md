# session-service Delta Specification

共同 Schema：`session-service@0.13.0`（原 `0.12.0`）。

## MODIFIED Requirements

### Requirement: 模型失败的公开重试分类

模型协议失败 SHALL 在三语言公开失败轮次投影面（`turns()`）统一附带读时派生的 `retryable` 布尔（Python/Rust 同时按读时投影在顶层同步暴露 `details` 并保留 `error` 对象兼容），含义为「以同一冻结请求再发一次是否可能得到不同结果」，并作为 `Profile.limits.modelRetry` 受控步内退避重试的封闭资格集合依据。它 SHALL NOT 表示终态可原地恢复或远端工具副作用可重做。`retryable` SHALL NOT 进入持久记录：它随公开投影按 `code` 由三语言一致的单一 15 码派生函数生成，因此词表调整不会让历史记录与当前分类产生两套结论。派生表 SHALL 覆盖该语言协议层会产出的全部模型码，并由枚举测试与协议层自身的 `(code, retryable)` 映射比对，禁止出现「协议可重试、公开面不写该键」的静默缺口。

持久化的 `attempt.error.details`、`turn.error.details`（针对模型错误；非模型 `ServiceError` 维持其既有结构化 `details`）以及 `WatchStream` 的 `attempt_retry.details` / `turn_failed` 详情 MUST 经按错误码索引的受控白名单过滤器 `publicDiagnostics(code, details)` 净化，仅允许无散文定位结构进入持久日志与公开事件：`transport`（封闭 7 枚举 `source` + 有界 `elapsedMs`/`bytes?`/`status?`）、`model-error`（仅提取安全 ASCII token `upstream.type`，严禁包含 `upstream.message`）、`incomplete-stream`（`elapsedMs`/`bytes?`）、`stream-idle-timeout`（`limit`/`elapsedMs`）、`rate-limit`（`status?`/`retryAfterMs?`）与 2xx 非 SSE `invalid-stream`（`status`/`code?`），并剥离一切未知键与跨错误码混入键。

#### Scenario: 可重试与不可重试的边界
- **WHEN** 读取一次模型失败的公开错误
- **THEN** `transport`、`rate-limit`、`incomplete-stream`、`stream-idle-timeout` 为可重试；`context-overflow`、`context-budget`、`model-auth`、`invalid-request`、`invalid-stream`、`invalid-usage`、`unsupported-finish-reason`、`protocol-closed`、`model-error`、`model-output-too-large`、`model-stream-too-large` 为不可重试
- **AND** 期限到期、逻辑额度耗尽、恢复结果未知、工具参数或执行失败、策略或边界拒绝、存储故障与会话损坏属非模型失败，不写 `retryable`

#### Scenario: 上游 token 的语义歧义不进入可重试桶
- **WHEN** 上游用同一 token（例如 `api_error`）既表示瞬态服务故障，又表示确定性的输出预算耗尽
- **THEN** 该 token 不映射为可重试的 `transport`；它落 `model-error` 并保留 `upstream.type`（即使内存态曾解析过 `upstream.message` 也不得连带丢弃 `upstream.type` 或泄露 `upstream.message`），由宿主依据稳定码与摘录判定，SDK 不据上游文案或单一 token 承诺可重试性

#### Scenario: transport 与 stream-idle-timeout 失败经白名单持久化至 attempt 与 turn 详情且不污染 stderr
- **WHEN** 模型采样遭遇中途 `stream-read-exception`（耗尽重试后整轮失败），期间上游错误体包含任意散文与密钥片段
- **THEN** `attempt.error.details`、`turn.error.details`、`turns()` 投影与 `turn_failed` 均携带 `{ transport: { source: 'stream-read-exception', elapsedMs, bytes } }`（且 `turns()` 读时派生 `retryable: true` 而日志中不落盘 `retryable`），不含任何上游散文或密钥，且默认向 `stderr` 写入 `0` 字节

### Requirement: Session 活动投影与范围观察
`Session` SHALL 提供同步活动快照查询与统一的有界事件流订阅 `watch`，支持按整会话或指定 `conversationId` 过滤观察以下 **17 类事件族**，且观察读取无需传入任何业务主体鉴权参数：
1. 订阅建立首帧立即推送当前已提交边界 `commitSeq` 的 `snapshot` 活动快照（其中每个对话活动项包含 `activeHeadline: string | null` 及可选 `taskBoard` 进度计数摘要）；
2. 模型流式采样期间推送瞬态增量预览 `delta`（三语言统一携带 `{ type: "delta", conversationId, turnId, requestRef, attempt, kind: "text" | "reasoning", blockIndex, text, sequence }`，每次尝试 `sequence` 从 `1` 递增；自定义协议省略 `blockIndex` 时运行时按同尝试 `(lastKind, blockIndex)` 自动补齐非负整数，忽略空文本分片）；
3. 持久边界提交时推送轮次事件（`turn_started`、`turn_completed`、`turn_failed`［三语言统一在顶层透出经白名单净化的可选 `details` 且缺省时省略非 `null`，Python/Rust 同时保留 `error.details`］、`turn_cancelled`）、对话状态与 11 相位跃迁（`conversation_state`）、工具状态变更（`tool`）、步级模型用量事件（`usage`）、人工交互单变更（`interaction`）以及对话任务黑板变更（`task_board`，携带 `{ type: "task_board", conversationId, commitSeq, rev, activeHeadline, summary, items }`）：
   - **`tool` 事件有界完整契约**：统一包含 `type: "tool"`、`commitSeq`、`conversationId`、`turnId`、`requestId`、`callRef`、可选 `callId`（`0.12.0+` 新提交调用恒有值；读取旧版无顶层 `callId` 的 v6 记录时回退 `schedule.callId` 或省略）、`name`、`status`（`'running' | 'succeeded' | 'failed' | 'not-executed' | 'backgrounded'`）、`dispatchStarted`，以及按需附带的 `interactionId`、`errorCode`、`error`、`effectUncertain`、`argumentsBytes`（内联时为 `rawArguments` 精确 UTF-8 字节数；外置时为持久化的外置参数产物字节数；超限时为已记录的超限字节数）、`argumentsOversized`、`rawArguments`（**仅当原始参数内联且非内部外置/超限标记且 UTF-8 字节长度 `<= 4,096` 时附带完整原始 JSON 字符串；超过 `4,096` 字节、外置至 `artifacts/` 或超限时 MUST 省略 `rawArguments`，严禁发出被截断的残缺 JSON 或内部标记字符串，亦严禁内联工具大结果证据**）与 `schedule`（`{ batchRef, ack?: "running" | "queued", delivered?: boolean }`）；凡 `call:<callRef>` 发生状态、`dispatchStarted`、`interactionId`、`schedule.ack`、`schedule.delivered` 或错误变化提交时 MUST 派生推送 `tool` 事件；
   - **第 16 类事件 `usage`（步级实时 Token / Cache 用量）**：凡任意 `attempt:<requestRef>:<number>`（覆盖 `turn | sideband | probe | compaction | recall` 全用途，含不推进时间线游标的会计提交路径，且须为状态首次进入终态 `prevStatus !== newStatus`）提交至终态（`'succeeded' | 'failed' | 'cancelled' | 'interrupted'`）且五维计量字段（`input`、`output`、`cacheRead`、`cacheWrite`、`reasoning`）经非负安全整数过滤后至少存在 1 项合法值（接受 `0`，排除 `null`/布尔值）时，MUST 在日志追加成功且会话未关闭后零磁盘重读地派生 `{ type: "usage", commitSeq, conversationId, turnId?, requestRef, attempt, purpose, model, status, usage, finalFields? }`（其中 `finalFields` 为非空协议确认字段名子集数组，缺省或为空时省略）；若与 `turn_completed`/`turn_failed`/`turn_cancelled` 处于同一提交批次，MUST 排在终态 `turn_*` 事件之前交付；
4. 领域工具调用 `report_progress` 时推送有界瞬态进度 `tool_progress`（`summary` 摘要上限 512 个 Unicode 码点，零日志落盘；后台已交接任务在终结前调用 `report_progress` 继续沿原 `callRef` 推送），成对的上下文压缩起止通知 `compaction_started` 与 `compaction_settled`（凡已发出 `compaction_started` 即使被抢占取消也 MUST 成对发出 `compaction_settled`），以及第 17 类瞬态重试通知 **`attempt_retry`**（仅在失败 `attempt:<requestRef>:k` 持久提交返回 `commitSeq` 且会话未关闭后、退避睡眠开始之前推送 `{ type: "attempt_retry", commitSeq, conversationId, turnId?, requestRef, purpose, model, failedAttempt, nextAttempt, maxAttempts, delayMs, code, hadDelta, details? }`，其中 `turnId` 仅在 `purpose === 'turn'` 时存在、非 `turn` 省略且非 `null`，`details` 经 `publicDiagnostics` 净化并在无值时省略且非 `null`，`hadDelta` 在非 `turn` 用途恒为 `false`；使宿主在 `hadDelta === false` 时展示重试进度、在 `hadDelta === true` 时丢弃 `failedAttempt` 的未落盘流式草稿缓冲；若该失败尝试携带部分 `usage`，`usage` 事件 MUST 先于 `attempt_retry` 交付）；
5. 对话有效工具池因 `server.updateSurface` 或 `session.setOverrides` 发生实质变化时，按对话推送有界瞬态事件 `tools_changed`（携带 `{ type: "tools_changed", conversationId, generation, overridesRev, addedGroups, removedGroups, disabledGroups, enabledGroups, addedTools, removedTools }`）；
6. 对话有效可见技能集（`liveCatalog ∩ profileAllowed`）因 `server.updateSurface`（含 `profiles` 权限变更）或 `SkillLoader` 重载发生规范描述符变化时，按受影响未关闭对话（含 `ephemeral`、不含 `closed`）推送有界瞬态事件 **`skills_changed`**（携带 `{ type: "skills_changed", conversationId, generation, addedSkills, removedSkills, updatedSkills }`，数组按 ASCII 排序，不含技能正文或宿主磁盘路径，计入统一 128 条 / 1 MiB 观察缓冲预算）；
7. 消费端落后超出有界观察缓冲（最多 128 条或 1 MiB）时，观察流 MUST 清空未交付缓冲并以结构化错误 `slow-observer`（503，携带 `details: { constraint: "observation", lastCommitSeq }`）显式结流，严禁静默丢弃事件；会话正常关闭或静止删除时清空缓冲并干净结束流。

#### Scenario: 按指定 conversationId 订阅子对话实时活动
- **WHEN** 根对话派生子对话 `C1` 并并发执行带 `report_progress` 的领域工具（及可选 `task_board` 更新），宿主以 `conversationId: 'C1'` 订阅 `watch`
- **THEN** 订阅流首帧收到 `snapshot`，随后仅精确收到 `C1` 的 `turn_started`、`delta`、`usage`、`tool`（含 `callId` 与 `<= 4096 B` `rawArguments`）、`tool_progress`（含 `summary`）、（可选 `task_board`）与 `turn_completed` 事件，不混入根对话或其他兄弟对话事件

#### Scenario: 单 Turn 多步采样与 sideband 在 turn_completed 前实时推送步级 usage 事件
- **WHEN** 对话在单次 Turn 内连续执行 3 步工具采样，并并发执行一次带真实 Token 用量的 `sideband` 旁路采样
- **THEN** 观察流在每一步模型尝试落盘时即时收到 `type: "usage"` 事件（含 `conversationId`、`requestRef`、`attempt`、`purpose`、`model`、`status: "succeeded"` 与 5 维 `usage`，主循环含 `turnId` 且排在最终 `turn_completed` 之前，`sideband` 同样送达且按 `conversationId` 正确过滤）

#### Scenario: 步内重试依次推送 delta(attempt=1)、可选 usage、attempt_retry(hadDelta=true) 与 delta(attempt=2)
- **WHEN** 对话在 `attempt:1` 吐出部分文本 `delta` 与部分 `usage` 后发生 `stream-read-exception`，退避后在 `attempt:2` 成功返回新文本并结束轮次
- **THEN** `WatchStream` 严格按序收到 `delta(requestRef, attempt: 1, blockIndex: 0, sequence: 1)`、`usage(attempt: 1, status: "failed")`、`attempt_retry(failedAttempt: 1, nextAttempt: 2, hadDelta: true, code: "transport", details.transport.source: "stream-read-exception")`、`delta(requestRef, attempt: 2, blockIndex: 0, sequence: 1)`、`usage(attempt: 2, status: "succeeded")` 与 `turn_completed`

#### Scenario: Async ReAct 跨步工具的排队入参、schedule.ack 与迟到回流 schedule.delivered 全程可观测
- **WHEN** 开启 `toolScheduling` 的对话在同一批发出 1 个 `<= 4 KiB` 参数的慢 `bash`、1 个 `> 4 KiB` 参数的 `write_file` 与 1 个内置 `read_artifact`；慢 `bash` 超出合并窗被 ACK 为 `running`，并在后续步完成后经 `tool_scheduling_results` 回流交付
- **THEN** `WatchStream` 依次收到：Commit 1 `tool`（`bash` 与 `read_artifact` 含 `callId` 与完整 `rawArguments`；`write_file` 含 `callId` 与 `argumentsBytes > 4096` 且省略 `rawArguments`）、`PairReceipts` 时的 `tool`（携带 `schedule: { batchRef, ack: "running" }`）、终态 `tool`（`status: "succeeded"`），以及回流交付时的 `tool`（携带 `schedule: { batchRef, ack: "running", delivered: true }`）

#### Scenario: 动态加载或会话禁用 MCP 工具组时观察流按对话即时收到有界 tools_changed 事件
- **WHEN** 宿主已订阅 `session.watch({ conversationId: 'main' })`，随后调用 `server.updateSurface({ toolGroups: { 'mcp:github': ... } })` 再调用 `session.setOverrides({ toolGroups: { 'mcp:github': 'disabled' } })`
- **THEN** 观察流依次收到两条带 `conversationId: 'main'` 及递增 `generation`/`overridesRev` 的 `tools_changed` 瞬态事件（前者含 `addedGroups: ['mcp:github']`，后者含 `disabledGroups: ['mcp:github']`），且不泄露任何外部命令或凭证

#### Scenario: SkillLoader 变动仅向受影响对话推送 skills_changed 且遵守观察范围与缓冲预算
- **WHEN** 会话内对话 C1 允许 `domain/*`、对话 C2 仅允许 `ops/*`，宿主分别订阅 C1 与 C2 的 `watch`，随后 `SkillLoader` 监测到 `domain/rust/SKILL.md` 正文或元数据更新并重载
- **THEN** C1 观察流收到 `{ type: "skills_changed", conversationId: "C1", generation, addedSkills: [], removedSkills: [], updatedSkills: ["domain/rust"] }`，C2 观察流零噪音事件

#### Scenario: 慢消费者超出缓冲预算收到带 lastCommitSeq 的 slow-observer 并重连恢复
- **WHEN** 观察者停止读取使待交付事件超出有界缓冲上限
- **THEN** 观察流抛出 `slow-observer` 错误且 `details.lastCommitSeq` 精确等于该观察者最后成功接收的已提交序号；重新调用 `watch` 立即获得最新 `snapshot`
