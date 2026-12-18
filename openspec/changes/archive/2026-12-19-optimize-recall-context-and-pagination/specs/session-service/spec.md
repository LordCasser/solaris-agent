## MODIFIED Requirements

### Requirement: Session 活动投影与范围观察
`Session`（及各语言对齐的 `ConversationHandle`）SHALL 提供同步活动快照查询与统一的有界事件流订阅 `watch`，支持按整会话或指定 `conversationId` 范围，以及按 **19 个规范事件类型判别值**（`snapshot`、`activity`、`delta`、`turn_started`、`turn_completed`、`turn_failed`、`turn_cancelled`、`conversation_state`、`conversation_binding`、`tool`、`usage`、`attempt_retry`、`tool_progress`、`interaction`、`task_board`、`compaction_started`、`compaction_settled`、`tools_changed`、`skills_changed`）通过互斥的 `includeTypes` / `excludeTypes` 过滤观察以下 **18 类事件族**，且观察读取无需传入任何业务主体鉴权参数：
1. 订阅建立首帧：若当前事件过滤允许 `snapshot`（默认及未排除 `snapshot` 情形），立即推送当前已提交边界 `commitSeq` 的 `snapshot` 活动快照（其中每个对话活动项包含 `model: string`、非空生效推理强度时的可选 `effort?: string`、`activeHeadline: string | null` 及可选 `taskBoard` 进度计数摘要）；若 `snapshot` 被 `excludeTypes` 排除或未包含在 `includeTypes` 中，则跳过首帧快照投影与入队，但对显式传入的 `conversationId` 仍 MUST 校验存在性（不存在报 `404 conversation-not-found`）；
2. 模型流式采样期间推送瞬态增量预览 `delta`（三语言统一携带 `{ type: "delta", conversationId, turnId, requestRef, attempt, kind: "text" | "reasoning", blockIndex, text, sequence }`，每次尝试 `sequence` 从 `1` 递增；自定义协议省略 `blockIndex` 时运行时按同尝试 `(lastKind, blockIndex)` 自动补齐非负整数，忽略空文本分片）；
3. 持久边界提交时推送轮次事件（`turn_started`、`turn_completed`、`turn_failed`［三语言统一在顶层透出经白名单净化的可选 `details` 且缺省时省略非 `null`，Python/Rust 同时保留 `error.details`］、`turn_cancelled`）、对话状态与 11 相位跃迁（`conversation_state`）、**第 18 类事件对话绑定变更（`conversation_binding`）**、工具状态变更（`tool`）、步级模型用量事件（`usage`）、人工交互单变更（`interaction`）以及对话任务黑板变更（`task_board`，携带 `{ type: "task_board", conversationId, commitSeq, rev, activeHeadline, summary, items }`）：
   - **第 18 类事件 `conversation_binding`（实时绑定变更）**：凡持久提交实际改变了已存在对话（非新创建对话）的有效绑定三元组 `(effectiveModel, effectiveEffort, effectiveMaxOutputTokens)`（覆盖 `conversations.configure()` 立即生效、`BoundaryCommit` 吸收排队配置、`directive()` 改绑定、`followUp` 纯配置排空，以及由 `bindingFallback` 触发的自动回落写回［`directive`/`configure`/`BoundaryCommit`/`drainNextFollowUp`/`rewind`/`rebind`］），MUST 派生推送 1 条 `{ type: "conversation_binding", commitSeq, conversationId, model, effort?, maxOutputTokens?, changedFields, fallbackReason? }`（`changedFields` 为按 ASCII 升序排列的非空子集 `["effort" | "maxOutputTokens" | "model"]`；`effort` 与 `maxOutputTokens` 为 `null` 或未设置时省略；仅当本次变更由 `bindingFallback` 触发时附带可选 `fallbackReason: "effort-unsupported" | "model-unavailable"`，非回落变更省略该键；不复用 `conversation_state`）；
   - **`tool` 事件有界完整契约**：统一包含 `type: "tool"`、`commitSeq`、`conversationId`、`turnId`、`requestId`、`callRef`、可选 `callId`、`name`、`status`（`'running' | 'succeeded' | 'failed' | 'not-executed' | 'backgrounded'`）、`dispatchStarted`，以及按需附带的 `interactionId`、`errorCode`、`error`、`effectUncertain`、`argumentsBytes`、`argumentsOversized`、`rawArguments`（仅当原始参数内联且非内部外置/超限标记且 UTF-8 字节长度 `<= 4,096` 时附带）与 `schedule`；
   - **第 16 类事件 `usage`（步级实时 Token / Cache 用量）**：凡任意 `attempt:<requestRef>:<number>`（覆盖 `turn | sideband | probe | compaction` 全 4 类用途，含不推进时间线游标的会计提交路径，且须为状态首次进入终态 `prevStatus !== newStatus`）提交至终态（四语言统一封闭三终态 `'succeeded' | 'failed' | 'cancelled'`）且五维计量字段经非负安全整数过滤后至少存在 1 项合法值（接受 `0`，排除 `null`/布尔值）时，MUST 在日志追加成功且会话未关闭后零磁盘重读地派生 `{ type: "usage", commitSeq, conversationId, turnId?, requestRef, attempt, purpose, model, status, usage, finalFields? }`；若与 `turn_completed`/`turn_failed`/`turn_cancelled` 处于同一提交批次，MUST 排在终态 `turn_*` 事件之前交付；
4. 领域工具调用 `report_progress` 时推送有界瞬态进度 `tool_progress`，成对推送 `compaction_started` 与 `compaction_settled`（统一封闭 `status` 与 `reason` 词表，包含 `'compaction-input-too-large'`），以及第 17 类瞬态重试通知 **`attempt_retry`**；
5. 对话有效工具池因 `server.updateSurface` 或 `session.setOverrides` 发生实质变化时，按对话推送有界瞬态事件 `tools_changed`；
6. 对话有效可见技能集（`liveCatalog ∩ profileAllowed`）因 `server.updateSurface` 或 `SkillLoader` 重载发生规范描述符变化时，按受影响未关闭对话推送有界瞬态事件 **`skills_changed`**；
7. 消费端落后超出有效有界观察缓冲（默认最多 `128` 条或 `1 MiB`，可经 `AgentServerOptions.watch` 与单次订阅 `WatchOptions` 在硬边界 `[1, 16_384]` 条与 `[1 KiB, 64 MiB]` 内配置，并支持可选无损按对话流因果屏障合并 `coalesceDeltas`［默认 `false`］）时，观察流 MUST 清空未交付缓冲并以结构化错误 `slow-observer`（503，携带 `details: { constraint: "observation", lastCommitSeq }`）显式结流，严禁静默丢弃已订阅事件；会话正常关闭或静止删除时清空缓冲并干净结束流。

#### Scenario: 按指定 conversationId 订阅子对话实时活动
- **WHEN** 根对话派生子对话 `C1` 并并发执行带 `report_progress` 的领域工具（及可选 `task_board` 更新），宿主以 `conversationId: 'C1'` 订阅 `watch`，随后调用 `conversations.configure('C1', { model: 'p/m2', effort: 'low' })`
- **THEN** 订阅流首帧 `snapshot` 包含 `C1` 的 `model` 与有效 `effort?`；随后仅精确收到 `C1` 的 `turn_started`、`delta`、`usage`、`tool`（含 `callId` 与 `<= 4096 B` `rawArguments`）、`tool_progress`（含 `summary`）、`conversation_binding`（`model: 'p/m2'`, `effort: 'low'`, `changedFields: ['effort', 'model']`）、（可选 `task_board`）与 `turn_completed` 事件，不混入根对话或其他兄弟对话事件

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

### Requirement: 模型错误策略装配校验、运行态隔离与诊断诚实性
`AgentServerOptions.modelErrorPolicy` SHALL 作为纯运行态策略参与服务装配与错误诊断投影，并严格遵守以下可观察契约：
- **装配期零副作用校验**：`createAgentServer` MUST 在触碰磁盘、创建数据目录、获取卷/会话排他锁、连接可选 MCP 工具源或绑定 `SkillLoader` 之前同步校验 `modelErrorPolicy`；传入非法配置（非法模式、非函数、Python 异步协程函数、Go `Default` 混传 `CustomFn` 或 `Custom` 缺 `CustomFn` 等）MUST 以 **`400 invalid-server-config`**（`details: { field: "modelErrorPolicy" }`）拒绝；
- **持久化与指纹零漂移**：`modelErrorPolicy` 不写入 `SessionJournal`，不改变 `SESSION_SCHEMA_VERSION = 8` 与 `implementationHash` v8，且不随 `server.updateSurface` 热更新；服务冷重启更换 `modelErrorPolicy` SHALL NOT 触发 `409 implementation-incompatible`；
- **观察流与持久化诊断诚实性**：当自定义 `modelErrorPolicy` 对非默认重试码（如 `model-error`、`invalid-stream`、`invalid-request`）决定 `retry` 时，持久化的 `attempt:<ref>:<k>.error`、`WatchStream` 发射的 `attempt_retry` 事件以及最终失败时的 `turn_failed` / `turns()` MUST 统一保留真实原始 `ModelError.code` 与经 `publicDiagnostics(code, details)` 净化的有界详情（绝不伪造 `transport` 或丢弃 `details.upstream`）；默认 `'default'` 策略下 `attempt_retry.code` 运行期取值仍严格落于 4 个 `RETRYABLE_MODEL_CODES` 内；
- **封闭枚举与读时 `retryable` 投影不变**：`RETRYABLE_MODEL_CODES`（4 项）、`NonRetryableModelCodes`（11 项）、`TRANSPORT_SOURCES`（7 项）、`INVALID_STREAM_REASONS`（16 项）及 `turns()` 基于 15 码表的读时 `retryable` 派生保持严格不变；因自定义策略回调异常或非法返回触发的 `400 invalid-model-error-policy` 属于非模型 `ServiceError`，在 `turns()` 中 MUST 省略 `retryable` 键并保留受控结构化 `details: { reason }`。

#### Scenario: 非法 modelErrorPolicy 在装配期零磁盘零锁副作用被拒，合法切换跨重启保持指纹兼容
- **WHEN** 用例 A：宿主传入非法 `modelErrorPolicy` 调用 `createAgentServer`（附带未创建目录与 `SkillLoader`）；用例 B：会话在默认策略下完成一轮后关闭服务，重启时更换为自定义 `modelErrorPolicy` 并调用 `openSession`
- **THEN** 用例 A 立即以 `400 invalid-server-config`（`details.field === 'modelErrorPolicy'`）拒绝，未创建任何目录/锁文件且未绑定 `SkillLoader`；用例 B 中 `openSession` 返回 `compatible: true`（`implementationHash` v8 逐字节不变，零 `409`）

#### Scenario: 自定义策略重试非默认错误码与回调异常时的公开投影保持诚实与枚举零漂移
- **WHEN** 用例 A：自定义 `modelErrorPolicy` 对 `model-error`（带 `upstream.type = 'gateway_reset'`）重试至耗尽 `maxAttempts: 2`；用例 B：自定义回调抛出异常触发 `400 invalid-model-error-policy`
- **THEN** 用例 A 中 `attempt:1`/`attempt:2`、`attempt_retry`、`turn_failed` 与 `turns()` 均保留 `code: 'model-error'` 与 `details.upstream.type === 'gateway_reset'`，`turns()` 读时派生 `retryable: false`；用例 B 中 `turn_failed` 与 `turns()` 报告 `code: 'invalid-model-error-policy'`、`details: { reason: 'callback-threw' }` 且 `turns()` 省略 `retryable`（不写 `true`/`false`），同时 `attempt:1` 保留原始上游失败详情；四项封闭诊断枚举集合长度与元素保持严格不变

### Requirement: 已取消轮次部分输出的只读投影、分支一致性与观察流轻量隔离
`Session.turns()`、`ConversationHandle.turns()` 与无锁只读 `SessionInspector.turns()`（含显式 `branchId` 分支查询）SHALL 在 `status === "cancelled"` 的轮次条目上统一透传可选的 `partialOutput`（深拷贝隔离，不存在时省略），并与时间线分支、分叉、压缩和实时观察流保持以下不变量：
- **分支与分叉一致性**：`partialOutput` 随 `conv:<cid>:turn:<turnId>` 存储于 `SessionJournal`（零外部产物文件依赖）；`rewind(pointId)` 回退至取消轮次之前的安全点时，新分支 `turns()` MUST 自动不包含该取消轮次及其 `partialOutput`，而冻结旧分支经 `turns({ branchId })` 仍可只读回看；`forkSession()` MUST 无损继承活动分支（或指定安全点前缀）上已提交的 `partialOutput`；
- **分页 O(1) 原位回放契约**：宿主结合 `messagesPage`（任意 `latest`/`before`/`after`/`around` 模式）与 `turns()` 时，可通过 `partialOutput.afterMessageIndex` 直接匹配 `MessageView.index`（或 `null` 时置于对话首部）在单页内 O(1) 精准安放已取消流式草稿，无需额外联表扫描或自建客户端影子历史；
- **存储与实时流兼容零漂移**：`partialOutput` 在 Schema v8 与 `implementationHash` v8 下保持既有 `MessageRole`（5 项）、`RUNTIME_EVENT_KINDS`（12 项）与 `WatchEvent(turn_cancelled)` 轻量事件形态（不向 `WatchStream` 的 `turn_cancelled` 帧重复塞入大段部分正文）。

#### Scenario: 已取消部分输出在冷重开、无锁 inspectSession、forkSession 与 rewind 分支切换间保持确定性一致
- **WHEN** 对话在第 1 轮正常完成后，第 2 轮流式输出 `reasoning` + `text` 中途被 `cancel`；宿主依次执行：① `session.turns()` 与冷重开后 `openSession().turns()` 及无锁 `inspectSession().turns()` 校验；② `forkSession()` 后在新会话查询 `turns()`；③ 回退 `rewind()` 到第 1 轮安全点并分别查询活动分支与旧分支 `turns({ branchId })`
- **THEN** ① 冷/暖/无锁只读三处返回的 `partialOutput`（含 `text`、`blocks`、`requestRef`、`attempt`、`afterMessageIndex`、`truncated`）逐字段一致，修改返回对象不污染内存状态，且实时 `WatchEvent(turn_cancelled)` 未夹带大正文；② 分叉会话完整保留该 `partialOutput`；③ 回退后的新活动分支不包含第 2 轮及其 `partialOutput`，旧冻结分支通过 `branchId` 仍可读回完整 `partialOutput`
