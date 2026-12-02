# session-service Delta Specification

共同 Schema：`session-service@0.12.0`（原 `0.11.0`）。

## MODIFIED Requirements

### Requirement: Session 活动投影与范围观察
`Session` SHALL 提供同步活动快照查询与统一的有界事件流订阅 `watch`，支持按整会话或指定 `conversationId` 过滤观察以下 **16 类事件族**，且观察读取无需传入任何业务主体鉴权参数：
1. 订阅建立首帧立即推送当前已提交边界 `commitSeq` 的 `snapshot` 活动快照（其中每个对话活动项包含 `activeHeadline: string | null` 及可选 `taskBoard` 进度计数摘要）；
2. 模型流式采样期间推送瞬态增量预览 `delta`（区分 `text` 与 `reasoning`）；
3. 持久边界提交时推送轮次事件（`turn_started`、`turn_completed`、`turn_failed`、`turn_cancelled`）、对话状态与 11 相位跃迁（`conversation_state`）、工具状态变更（`tool`）、步级模型用量事件（`usage`）、人工交互单变更（`interaction`）以及对话任务黑板变更（`task_board`，携带 `{ type: "task_board", conversationId, commitSeq, rev, activeHeadline, summary, items }`）：
   - **`tool` 事件有界完整契约**：统一包含 `type: "tool"`、`commitSeq`、`conversationId`、`turnId`、`requestId`、`callRef`、可选 `callId`（`0.12.0+` 新提交调用恒有值；读取旧版无顶层 `callId` 的 v6 记录时回退 `schedule.callId` 或省略）、`name`、`status`（`'running' | 'succeeded' | 'failed' | 'not-executed' | 'backgrounded'`）、`dispatchStarted`，以及按需附带的 `interactionId`、`errorCode`、`error`、`effectUncertain`、`argumentsBytes`（内联时为 `rawArguments` 精确 UTF-8 字节数；外置时为持久化的外置参数产物字节数；超限时为已记录的超限字节数）、`argumentsOversized`、`rawArguments`（**仅当原始参数内联且非内部外置/超限标记且 UTF-8 字节长度 `<= 4,096` 时附带完整原始 JSON 字符串；超过 `4,096` 字节、外置至 `artifacts/` 或超限时 MUST 省略 `rawArguments`，严禁发出被截断的残缺 JSON 或内部标记字符串，亦严禁内联工具大结果证据**）与 `schedule`（`{ batchRef, ack?: "running" | "queued", delivered?: boolean }`）；凡 `call:<callRef>` 发生状态、`dispatchStarted`、`interactionId`、`schedule.ack`、`schedule.delivered` 或错误变化提交时 MUST 派生推送 `tool` 事件；
   - **第 16 类事件 `usage`（步级实时 Token / Cache 用量）**：凡任意 `attempt:<requestRef>:<number>`（覆盖 `turn | sideband | probe | compaction | recall` 全用途，含不推进时间线游标的会计提交路径，且须为状态首次进入终态 `prevStatus !== newStatus`）提交至终态（`'succeeded' | 'failed' | 'cancelled' | 'interrupted'`）且五维计量字段（`input`、`output`、`cacheRead`、`cacheWrite`、`reasoning`）经非负安全整数过滤后至少存在 1 项合法值（接受 `0`，排除 `null`/布尔值）时，MUST 在日志追加成功且会话未关闭后零磁盘重读地派生 `{ type: "usage", commitSeq, conversationId, turnId?, requestRef, attempt, purpose, model, status, usage, finalFields? }`（其中 `finalFields` 为非空协议确认字段名子集数组，缺省或为空时省略）；若与 `turn_completed`/`turn_failed`/`turn_cancelled` 处于同一提交批次，MUST 排在终态 `turn_*` 事件之前交付；
4. 领域工具调用 `report_progress` 时推送有界瞬态进度 `tool_progress`（`summary` 摘要上限 512 个 Unicode 码点，零日志落盘；后台已交接任务在终结前调用 `report_progress` 继续沿原 `callRef` 推送），以及成对的上下文压缩起止通知：`compaction_started` 与 `compaction_settled`（凡已发出 `compaction_started` 即使被抢占取消也 MUST 成对发出 `compaction_settled`）；
5. 对话有效工具池因 `server.updateSurface` 或 `session.setOverrides` 发生实质变化时，按对话推送有界瞬态事件 `tools_changed`（携带 `{ type: "tools_changed", conversationId, generation, overridesRev, addedGroups, removedGroups, disabledGroups, enabledGroups, addedTools, removedTools }`）；
6. 对话有效可见技能集（`liveCatalog ∩ profileAllowed`）因 `server.updateSurface`（含 `profiles` 权限变更）或 `SkillLoader` 重载发生规范描述符变化时，按受影响未关闭对话（含 `ephemeral`、不含 `closed`）推送有界瞬态事件 **`skills_changed`**（携带 `{ type: "skills_changed", conversationId, generation, addedSkills, removedSkills, updatedSkills }`，数组按 ASCII 排序，不含技能正文或宿主磁盘路径，计入统一 128 条 / 1 MiB 观察缓冲预算）；
7. 消费端落后超出有界观察缓冲（最多 128 条或 1 MiB）时，观察流 MUST 清空未交付缓冲并以结构化错误 `slow-observer`（503，携带 `details: { constraint: "observation", lastCommitSeq }`）显式结流，严禁静默丢弃事件；会话正常关闭或静止删除时清空缓冲并干净结束流。

#### Scenario: 按指定 conversationId 订阅子对话实时活动
- **WHEN** 根对话派生子对话 `C1` 并并发执行带 `report_progress` 的领域工具（及可选 `task_board` 更新），宿主以 `conversationId: 'C1'` 订阅 `watch`
- **THEN** 订阅流首帧收到 `snapshot`，随后仅精确收到 `C1` 的 `turn_started`、`delta`、`usage`、`tool`（含 `callId` 与 `<= 4096 B` `rawArguments`）、`tool_progress`（含 `summary`）、（可选 `task_board`）与 `turn_completed` 事件，不混入根对话或其他兄弟对话事件

#### Scenario: 单 Turn 多步采样与 sideband 在 turn_completed 前实时推送步级 usage 事件
- **WHEN** 对话在单次 Turn 内连续执行 3 步工具采样，并并发执行一次带真实 Token 用量的 `sideband` 旁路采样
- **THEN** 观察流在每一步模型尝试落盘时即时收到 `type: "usage"` 事件（含 `conversationId`、`requestRef`、`attempt`、`purpose`、`model`、`status: "succeeded"` 与 5 维 `usage`，主循环含 `turnId` 且排在最终 `turn_completed` 之前，`sideband` 同样送达且按 `conversationId` 正确过滤）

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

### Requirement: 容错会话摘要枚举与无锁只读会话检视
`AgentServer` SHALL 提供异步只读枚举入口 `listSessionSummaries()` 与 100% 无锁只读检视入口 `inspectSession(sessionId)`（各语言按惯例命名；服务关闭后调用报 `503 server-closed`；同时支持 `'per-session-dir'` 与 `'flat'` 布局），二者均 MUST 不获取任何 `VolumeLock`（无论 `volume` 或 `session` 锁粒度）、不创建或修改锁文件、不修剪残缺尾行、不写入或删除 `index/`：
- **`listSessionSummaries()`**：按 `sessionId` 升序枚举 `sessionsRoot` 下的候选会话并返回逐项容错的 `SessionSummary[]`（`{ sessionId, status: 'ok' | 'unsupported_schema' | 'corrupt', isOpen, schemaVersion?, createdAt?, updatedAt?, rootProfileId?, foregroundConversationId?, messageCount?, conversationCount?, metadata?, errorCode? }`）：
  - 当前 `AgentServer` 已打开的会话直读内存并返回 `isOpen: true`；
  - 未打开会话优先执行 O(1) 首行 `session:meta`（含 `rootProfileId` 回退自 `conversation:<rootId>.profileKey`）预检 + 验证通过的 `manifest.json` 摘要头（含 `conversationMessageCounts`）；存在新增尾部时仅流式推进尾部（同步精确投影尾部 `session:meta` 更新与删空 `metadata` / `updatedAt`；若尾部包含 `current`/`branch:*`/`rewind:*` 或可疑异常则退化至只读暖 `Journal` 精确计算），无索引时只读流式扫描完整行；`updatedAt` 严格由活动分支逻辑时间戳最大值派生；`isOpen` 严格表示当前 `AgentServer` 实例是否已打开该会话；
  - 单个会话目录为旧版 `schemaVersion !== 6` 返回 `status: 'unsupported_schema'`（`schemaVersion: found`, `errorCode: 'session-schema-unsupported'`，省略其余可选字段），单个会话损坏或目录名与权威 `session:meta.sessionId` 不符返回 `status: 'corrupt'`（`errorCode: 'corrupt-session'`，省略其余可选字段），绝不导致整表失败；枚举期间并发被删除的目录（`ENOENT`）静默跳过。
- **`inspectSession(sessionId)`**：返回独立时间点只读同步句柄 `SessionInspector`（不注册进 `openSessions`；`server.close()` 等待在途 `inspectSession`/`listSessionSummaries` 完成，已返回的独立句柄自持只读句柄直至调用方 `close()`）：
  - 打开 `journal.jsonl` 一次并钉死 `(fd, snapshotLimitOffset = last_nl)`（Windows 以全共享模式打开不阻塞并发写删），绝不因同名会话删除重建发生跨会话串读；首行预检不存在或大小写不敏感文件系统别名不匹配报 `404 session-not-found`，`schemaVersion !== 6` 报 `409 session-schema-unsupported { found, supported: 6 }`，已提交完整区域损坏报 `503 corrupt-session`；
  - 当目标会话正被同一或另一 OS 进程活跃写入（含末尾存在未写完的半行无换行字节或并发轮换 `g/<gen>.idx`）时，MUST 无锁静默忽略未换行尾字节并在遇 `generationMissing` 时有界重试 1 次，基于截至 `snapshotLimitOffset` 的已提交前缀建立一致快照；
  - 统一暴露同步只读方法 `view()`（返回统一 11 字段 `InspectorSessionView`）、`conversations()`、`branches()`、`turns(opts?)`（省略 `conversationId` 取目标分支 `foregroundConversationId`）、`messagesPage()`、`messageSummaries()`、`toolFacts(opts?)`（支持可选 `branchId` 与 `includeArguments`，省略 `conversationId` 取目标分支全部对话；Rust 经 `tool_facts_with_options` 提供非破坏性选项扩展）、`toolFactsByRefs()`、`toolValue(callRef, opts?)`、`artifactSource(artifactRef, opts?)`、`readArtifact(artifactRef, opts?)`、`usage()`、`listSafePoints()` 及幂等 `close()`（关闭后再次调用任何读取方法返回 `503 session-closed`）。

#### Scenario: 混合正常、尾部变基、旧版 v5、损坏目录与并发删除时 listSessionSummaries 逐项容错
- **WHEN** `sessionsRoot` 同时存在已打开的 `s_open`、带热索引且尾部有 `setForeground`/`updateMetadata`/`rewind` 的已关闭 `s_tail`、无索引的 `s_noindex`、`schemaVersion = 5` 的 `s_old_v5` 以及坏 JSON 的 `s_corrupt`
- **THEN** `listSessionSummaries()` 零写锁零改盘返回全部 5 项按 `sessionId` 升序的摘要：`s_open`（`ok`, `isOpen: true`）、`s_tail` 与 `s_noindex`（`ok`, `isOpen: false` 且 `foregroundConversationId`/`messageCount`/`conversationCount`/`metadata`/`updatedAt` 精确一致）、`s_old_v5`（`unsupported_schema`, `schemaVersion: 5`）、`s_corrupt`（`corrupt`, `errorCode: 'corrupt-session'`）

#### Scenario: 活跃写入进程持锁运行并轮换索引且存在未换行半尾行时 inspectSession 无锁零副作用读取
- **WHEN** 进程 A 在 `lockScope: 'session'` 下持有会话 `s1` 锁、持续追加并触发 `index/` 代际轮换（同时日志末尾存在未完成半行字节），进程 B 调用 `inspectSession('s1')`
- **THEN** 进程 B 不抢锁、不修尾、不写 `index/` 且不受旧代际清理影响即成功打开钉死快照，可通过 `view()`、`branches()`、`turns()`、`messagesPage()`、`messageSummaries()`、`toolFacts()`、`toolFactsByRefs()`、`toolValue()`、`artifactSource()`、`readArtifact()`、`usage()` 读取全部已完整提交事实且进程 A 写入与后续删除丝毫不受干扰

#### Scenario: 宿主仅凭 SessionInspector 完整导出多分支轨迹与多媒体产物而零直读 journal.jsonl 或 artifacts/
- **WHEN** 会话完成多轮含大工具结果（`> 8 KiB`）、`p1.` 续读展示文本与外置多模态图片（`> 8 KiB` `.bin`）后执行 `rewind` 形成 2 条分支；宿主在另一只读句柄调用 `inspectSession(sid)` 并依次调用 `branches()`、`turns({ branchId })`、`messagesPage({ branchId })`、`toolFacts({ branchId })`、`artifactSource(ref, { branchId })` 与 `readArtifact(ref, { branchId, offset, limit })`
- **THEN** 无需触碰任何内部磁盘文件即可完整重建两条分支的拓扑、轮次、消息、工具证据与逐字节验签的 `.json`/`.bin`/`p1.` 产物切片及一致溯源；对未引用哈希或跨分支产物，`artifactSource` 返 `null`/`None`、`readArtifact` 返 `404 artifact-not-found`，对文件被篡改的已引用产物 `readArtifact` 返 `503 artifact-unavailable`

### Requirement: 面向宿主的受控只读产物分片读取（readArtifact）
`Session` 与 `SessionInspector` SHALL 同步暴露面向宿主的受控只读产物读取接口 `readArtifact(artifactRef, options?)`（Python/Rust `read_artifact`），使宿主在零直读内部 `artifacts/` 目录的前提下安全还原工具证据、大参数、响应正文、续读文本与外置多模态图片二进制：
- **输入与有界分片校验**：`artifactRef` 仅接受 `p1.<64-hex>` 或裸 `<64-hex>`（任何路径分隔符、相对路径或非法格式立即报 `400 invalid-arguments`）；`options` 支持可选 `branchId`（默认当前活动分支，未知返 `404 branch-not-found`）、`offset`（字节偏移，默认 `0`，`< 0` 报 `400`）与 `limit`（单次返回字节上限，默认 `1,048,576`［1 MiB］，范围 `1..=20,971,520`［20 MiB］，越界报 `400`）；
- **确定性分支归属、解析优先级、CAS 冲突决胜序与先验签后切片守卫**：MUST 验证 `artifactRef` 确由目标分支内已提交记录引用（不含未提交/排队 `pending-directive` 附件）：
  1. `p1.<64-hex>` 严格字面匹配目标分支可见 `CallMeta.p1 === artifactRef`（多调用碰撞取最早 `(firstCommitSeq ASC, changeIndex ASC)`）→ `<artifactsDir>/<continuationDigest>.json`（`kind: 'text'`，校验 SHA-256 === `continuationDigest`，溯源 `source.kind = 'tool_continuation'`）；
  2. 裸 `<64-hex>` 按严格子层确定顺序与跨语言一致决胜序匹配（禁止依赖无序哈希表迭代）：
     - (a1) 分支可见 `CallMeta.evidenceArtifactRef`（`tool_evidence`，`kind: 'json'`）→ (a2) 分支可见 `CallMeta.argsArtifactRef`（`tool_arguments`，`kind: 'json'`）→ (a3) 分支可见 `CallMeta.preparedArtifactRef`（`tool_prepared`，`kind: 'json'`），各子层独立扫描全部分支可见调用并取最早 `(firstCommitSeq ASC, changeIndex ASC)`；
     - (b) 分支可见 `RequestMeta.resultBodyArtifactRef`（合并时间线请求与会计区间可见请求后取最早 `(commitSeq ASC, requestRef ASCII ASC)`，`kind: 'json'`，TS `'flat'` 布局路由至 `responseArtifactsDir`，溯源 `source.kind = 'response_body'`）；
     - (c) 分支可见 `CallMeta.continuationDigest`（最早 `(firstCommitSeq ASC, changeIndex ASC)`，`kind: 'text'`，溯源 `source.kind = 'tool_continuation'`）；
     - (d1) 分支可见 `CallMeta.receiptImageRefs`（最早 `(firstCommitSeq ASC, changeIndex ASC)`，`tool_image`，`kind: 'binary'`）优先于 (d2) 分支可见 `MessageMeta.imageArtifactRefs`（最早 `(conversationId ASCII ASC, messageIndex ASC)`，`message_image`，`kind: 'binary'`，仅真实外置 `.bin` `artifactRef`，严禁将 `<= 8 KiB` 内联图片 `sha256` 误判为磁盘外置产物）；
  - 不属于目标分支的孤儿文件或未知哈希 MUST 返回 `404 artifact-not-found`；
  - 归属校验通过后，无论 `offset` 是否 `>= totalBytes` 或文件为空，MUST 先检查非符号链接普通文件并校验整文件 SHA-256（缺失、为符号链接或哈希失配一律返回 `503 artifact-unavailable`），通过后再应用 `offset`/`limit` 切片；
- **统一返回结构（`ArtifactSlice`）**：返回 `{ artifactRef, sha256, kind: 'json' | 'text' | 'binary', bytes, offset, totalBytes, done, source }`，其中 `source` 为与 `artifactSource` 完全一致的确定性溯源元数据；当 `offset >= totalBytes` 时返回空字节与 `done: true`，否则返回 `raw[offset .. min(offset + limit, totalBytes)]` 与 `done = (offset + bytes.length >= totalBytes)`。

#### Scenario: readArtifact 按分支归属与 SHA-256 分片读取三类产物并拒绝孤儿文件、越权分支与内联图片误报
- **WHEN** 分支 A 含外置 `.bin` 图片 `imgRef`（由工具返回）、内联 `<= 8 KiB` 图片（仅 `sha256` 无 `.bin`）、工具大证据 `evRef`、响应正文 `respRef`、续读产物 `p1Ref` 与目录内孤立垃圾文件 `<orphanHex>.json`；随后 `rewind` 至早于上述产物的安全点形成分支 B；宿主分别在分支 A 与分支 B 调用 `readArtifact`
- **THEN** 分支 A 按 `offset`/`limit` 分片精确读出 `imgRef`（`kind: 'binary'`, `source.kind: 'tool_image'`）、`evRef`（`kind: 'json'`, `source.kind: 'tool_evidence'`）、`respRef`（`kind: 'json'`, `source.kind: 'response_body'`）与 `p1Ref`（`kind: 'text'`, `source.kind: 'tool_continuation'`）且 SHA-256 验证通过；读取内联图片 `sha256`、孤立垃圾文件 `<orphanHex>` 或在分支 B 读取分支 A 产物均返回 `404 artifact-not-found`；篡改磁盘 `evRef` 字节后即使传入 `offset >= totalBytes` 亦返回 `503 artifact-unavailable`

## ADDED Requirements

### Requirement: 零磁盘 I/O 的产物溯源只读查询（artifactSource）
`Session` 与 `SessionInspector` SHALL 同步暴露纯内存只读产物溯源查询接口 `artifactSource(artifactRef, options?)`（Python/Rust `artifact_source`），供宿主在不打开磁盘产物文件、不执行整文件 SHA-256 计算、不改动面向模型 `read_artifact` 工具回执的前提下，O(1) 反查任意分支归属产物的生产者信息：
- **校验与生命周期**：已关闭句柄报 `503 session-closed`；`artifactRef` 非法格式报 `400 invalid-arguments`；未知 `branchId` 报 `404 branch-not-found`；不属于目标分支的合法引用返回 `null`/`None`（不触发磁盘读）；
- **统一解析规则与零盘读不变量**：复用与 `readArtifact` 完全一致的分支归属与 4 级确定性解析顺序（`p1.` → `CallMeta.{evidence, args, prepared}` → `RequestMeta.resultBody` → `CallMeta.continuationDigest` → `CallMeta.receiptImageRefs` → `MessageMeta.imageArtifactRefs`），仅读取内存 `SecondaryMetaIndex`，**SHALL NOT 打开 `artifacts/` 文件或触发 `journal.jsonl` 正文 `pread`**；
- **确定性 `ArtifactSource` 结构**：
  - `tool_continuation` / `tool_evidence` / `tool_arguments` / `tool_prepared` / `tool_image`：`{ artifactRef, sha256, contentKind, kind, callRef, toolName, conversationId, turnId? }`；
  - `response_body`：`{ artifactRef, sha256, contentKind: 'json', kind: 'response_body', requestRef, conversationId, turnId?, model, purpose }`；
  - `message_image`：`{ artifactRef, sha256, contentKind: 'binary', kind: 'message_image', conversationId, turnId?, messageIndex, role, callRef?, toolName? }`。

#### Scenario: 宿主对 p1 续读引用调用 artifactSource 零盘读还原来源工具与调用标识，且跨分支隔离
- **WHEN** 分支 A 中 `bash` 工具产生大输出 `p1.<sha256>`（与 `load_skill` 产生大技能溢出 `p1.<sha256>`），随后 `rewind` 形成不含该调用的分支 B，且宿主删除底层磁盘产物文件以验证零盘读
- **THEN** 在分支 A 调用 `artifactSource(p1Ref)` 零磁盘访问立即返回 `{ artifactRef: p1Ref, sha256, contentKind: 'text', kind: 'tool_continuation', callRef, toolName: 'bash', conversationId, turnId }`（即使磁盘文件已缺失也不报 `503`）；在分支 B 调用返回 `null`/`None`；对非法格式报 `400 invalid-arguments`，对未知 `branchId` 报 `404 branch-not-found`
