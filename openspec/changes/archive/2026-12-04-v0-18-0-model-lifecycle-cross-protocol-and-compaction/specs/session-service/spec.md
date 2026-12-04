## MODIFIED Requirements

### Requirement: 进程恢复与版本固定

服务 SHALL 按持久记录及原配置、期限和实现依赖恢复。先按共享停止顺序处理终态、停止和到期；若会话结构实现指纹漂移或引用完整性失配（`compatible: false`），则保持只读可见且支持通用取消，待宿主显式 `rebind()` 后方可继续推进。

宿主 SHALL 在启动时或修复条件后显式调用 SDK 的恢复入口（`recover()`）；该入口负责完整恢复检查，检查通过且没有新停止才按保守恢复语义收口未完成工作或恢复待决交互/排队排空。读取与重复提交不触发恢复。

对话历史 SHALL 以不可变消息记录保存；冻结请求固定准备时的完整历史前缀，后续检查点更新不复制历史正文。追加消息 SHALL 与对应的输入、工具回执或终态同批提交。结果、计数和取消状态更新不得重复保存历史正文，也不得通过提高单批上限代替消除重复。

#### Scenario: 长历史请求恢复与后续输入
- **WHEN** 对话已有大量完整历史，冻结请求发出尝试后接纳排队输入，随后进程在尝试终结前崩溃关闭并由宿主显式调用 `recover()`
- **THEN** 恢复按保守边界结算原未终结尝试与受影响轮次（绝不隐式重发已中断的冻结请求，日志不因收口更新重复写入历史正文），再按确定顺序排空排队输入进入新轮次

#### Scenario: 新消息与终态提交中断
- **WHEN** 新消息与关联检查点所在批次只写入部分字节便中断
- **THEN** 未完成批次不发布任何消息或终态；恢复沿原检查点处理，已经保存的模型结果不重新采样，历史不重复追加

#### Scenario: 完成后重启并修改部署默认内容
- **WHEN** 已完成输入所在服务重启，部署默认提示词已变化
- **THEN** 原输入返回保存的结果，旧 session 不改用新默认内容重新执行

#### Scenario: 写入结果不明
- **WHEN** 一次提交的写入失败或结果无法确认
- **THEN** 服务停止该 session 派发，重新读取记录判断事实，不以旧内存状态确认成功

#### Scenario: 实现指纹漂移时取消未完成工作
- **WHEN** session 因结构实现变更处于 `compatible: false`，宿主对其发起取消
- **THEN** 服务保存停止决定并完成通用收尾，不调用旧业务函数或模型；读取和观察本身仍不触发恢复执行

#### Scenario: 恢复检查期间关闭
- **WHEN** `recover()` 正等待存储检查，宿主关闭该 session
- **THEN** 这次恢复不能重新启用执行；之后新的显式恢复重新检查条件，不采用旧恢复的结果。关闭前尚未提交的输入也不能跨过这次关闭继续接纳；已保存的取消或终态不复活

#### Scenario: 停止决定已保存但收尾写入失败
- **WHEN** 已保存失败或取消决定，终态写入失败
- **THEN** 停止该 session 派发并拒绝沿旧内存确认结果；错误不能成为无人接管的后台拒绝，重新打开后沿保存的停止决定收尾，不改成成功或重发模型

### Requirement: 消息分页的公开形状

消息分页结果 SHALL 在保留既有顺序游标分页能力的同时，在 `Session`、`ConversationHandle` 与只读 `SessionInspector` 上统一提供**索引化范围分页 `messagesPage`** 与**轻量大纲目录 `messageSummaries`**（各语言按惯例命名）：
- **`messagesPage`** 支持四种互斥索引定位查询：`latest`（`{ limit }`）、`before`（`{ index, limit }`）、`after`（`{ index, limit }`）与 `around`（`{ index, before, after }`），并支持可选 `branchId`（缺省当前活动分支，不存在报 `404 branch-not-found`；三语言既有 `listSafePoints` 对未知 `branchId` 同步统一为 `404 branch-not-found`）、可选 `conversationId`（缺省取目标 `branchId` 分支视图下的 `foregroundConversationId`，按目标分支校验存在性，不存在报 `404 conversation-not-found`）与可选紧凑 UTF-8 JSON 字节上限 `maxBytes`（非法参数如 `limit` 越出 `1..=500`、`before`/`after` 越出 `0..=500`、负 `index` 或 `maxBytes < 1` 统一报 `400 invalid-arguments`）。返回 `MessagesPage`：`{ conversationId, branchId, commitSeq, totalMessages, items, hasOlder, hasNewer }`：
  - `items` MUST 恒按物理消息下标 `index` 严格升序排列，保留各自原始 `index`、角色、正文、工具声明批及完整配对字段（`tool` 消息恒具持久化 `callId`，不得依赖跨页扫描前序消息补齐），且 SHALL NOT 在消息页内重复内嵌关联工具事实副本（配对工具事实由正交 `toolFactsByRefs` 提供）；
  - 指定 `maxBytes` 时按紧凑 UTF-8 JSON 计量：`latest`/`before` 由新向旧填充后逆转为升序，`after` 由旧向新填充，`around` 优先装入锚点 `index` 再对称向外扩展且遇首条超限候选即刻终止（保证 `items` 恒为无空洞连续区间）；若窗口内至少存在 1 条消息且锚点最近的第 1 条消息自身已超出 `maxBytes`，MUST 仍返回该第 1 条消息并立即停止，防止零推进死循环；`hasOlder`/`hasNewer` 严格按唯一饱和算术边界公式判定；
  - 仅按需浅读取本页命中的消息记录（外置响应结果走浅水合，严禁递归展开历史冻结请求消息列表），SHALL NOT 为取单页触发目标对话全量历史消息物化。
- **`messageSummaries`** 支持可选 `branchId`、`conversationId`（按目标 `branchId` 解析缺省与存在性）、角色白名单 `roles`（`user | assistant | tool | system`，集合去重，非法角色报 `400 invalid-arguments`）、`cursor`（0-based 匹配偏移，默认 `0`，`cursor >= totalMatching` 返回空页）、`limit`（默认 `200`，范围 `1..=1000`）与 `maxPreviewChars`（默认 `160`，范围 `0..=512`），返回 `MessageSummaryPage`：`{ conversationId, branchId, commitSeq, totalMessages, totalMatching, items, nextCursor }`，每项为纯中性结构 `{ index, role, turnId, createdAt, hasToolCalls, toolCallCount, contentBytes, preview, synthetic, callRef?, name?, isError? }`（`contentBytes` 仅计真实文本 UTF-8 字节，纯图片消息为 `0` 且 `preview` 源回退为 `"[image]"`；`preview` 按 Unicode 标量码点确定性截断；`role === 'tool'` 时 `createdAt` 恒为 `null`；热索引命中时不得触发历史消息正文磁盘读取）。

工具回执消息的公开字段集 SHALL 继续保持完整配对身份（`callRef`、`callId`、`name`、`isError`），其余角色按既有字段集投影；既有顺序游标契约保持兼容不变。

#### Scenario: 末页与续读
- **WHEN** 读取方通过 `messagesPage({ mode: 'latest', limit: 20 })` 拉取最新一页，再以 `items[0].index` 调用 `before` 向上翻页，并调用 `around` 跳转到早期任意下标，且对包含超大单条消息的区间传入较小的 `maxBytes`
- **THEN** 每页 `items` 均严格按 `index` 升序、连续无空洞排列且 `hasOlder`/`hasNewer` 精确反映边界；连续翻页并集无遗漏无重叠等于完整可见历史；遇到单条超过 `maxBytes` 的消息仍保底返回该锚点消息而不陷入空页死循环；带外置响应结果的助手消息浅读取不触发历史冻结请求级联

#### Scenario: 轻量大纲分页零正文读取且跨语言按 Unicode 码点确定性截断
- **WHEN** 对话包含 300 条含多字节中文、4 字节 Emoji 与纯图片块的混合角色消息且热索引已就绪，调用方按 `roles: ['user', 'assistant']`、`limit: 50`、`maxPreviewChars: 24` 分页调用 `messageSummaries`
- **THEN** 返回精确匹配的子集与 `nextCursor`，纯图片消息 `contentBytes === 0` 且 `preview === '[image]'`，所有 `preview` 均严格不超过 24 个 Unicode 码点且无半截代理对/UTF-8 损坏，且全程不触发对历史消息正文的磁盘读取

### Requirement: Session 活动投影与范围观察
`Session` SHALL 提供同步活动快照查询与统一的有界事件流订阅 `watch`，支持按整会话或指定 `conversationId` 过滤观察以下 **18 类事件族**，且观察读取无需传入任何业务主体鉴权参数：
1. 订阅建立首帧立即推送当前已提交边界 `commitSeq` 的 `snapshot` 活动快照（其中每个对话活动项包含 `model: string`、非空生效推理强度时的可选 `effort?: string`、`activeHeadline: string | null` 及可选 `taskBoard` 进度计数摘要）；
2. 模型流式采样期间推送瞬态增量预览 `delta`（三语言统一携带 `{ type: "delta", conversationId, turnId, requestRef, attempt, kind: "text" | "reasoning", blockIndex, text, sequence }`，每次尝试 `sequence` 从 `1` 递增；自定义协议省略 `blockIndex` 时运行时按同尝试 `(lastKind, blockIndex)` 自动补齐非负整数，忽略空文本分片）；
3. 持久边界提交时推送轮次事件（`turn_started`、`turn_completed`、`turn_failed`［三语言统一在顶层透出经白名单净化的可选 `details` 且缺省时省略非 `null`，Python/Rust 同时保留 `error.details`］、`turn_cancelled`）、对话状态与 11 相位跃迁（`conversation_state`）、**第 18 类事件对话绑定变更（`conversation_binding`）**、工具状态变更（`tool`）、步级模型用量事件（`usage`）、人工交互单变更（`interaction`）以及对话任务黑板变更（`task_board`，携带 `{ type: "task_board", conversationId, commitSeq, rev, activeHeadline, summary, items }`）：
   - **第 18 类事件 `conversation_binding`（实时绑定变更）**：凡持久提交实际改变了已存在对话（非新创建对话）的有效绑定三元组 `(effectiveModel, effectiveEffort, effectiveMaxOutputTokens)`（覆盖 `conversations.configure()` 立即生效、`BoundaryCommit` 吸收排队配置、`directive()` 改绑定与 `followUp` 纯配置排空），MUST 派生推送 1 条 `{ type: "conversation_binding", commitSeq, conversationId, model, effort?, maxOutputTokens?, changedFields }`（`changedFields` 为按 ASCII 升序排列的非空子集 `["effort" | "maxOutputTokens" | "model"]`；`effort` 与 `maxOutputTokens` 为 `null` 或未设置时省略；不复用 `conversation_state`）；
   - **`tool` 事件有界完整契约**：统一包含 `type: "tool"`、`commitSeq`、`conversationId`、`turnId`、`requestId`、`callRef`、可选 `callId`（`0.12.0+` 新提交调用恒有值；读取旧版无顶层 `callId` 的 v6 记录时回退 `schedule.callId` 或省略）、`name`、`status`（`'running' | 'succeeded' | 'failed' | 'not-executed' | 'backgrounded'`）、`dispatchStarted`，以及按需附带的 `interactionId`、`errorCode`、`error`、`effectUncertain`、`argumentsBytes`（内联时为 `rawArguments` 精确 UTF-8 字节数；外置时为持久化的外置参数产物字节数；超限时为已记录的超限字节数）、`argumentsOversized`、`rawArguments`（**仅当原始参数内联且非内部外置/超限标记且 UTF-8 字节长度 `<= 4,096` 时附带完整原始 JSON 字符串；超过 `4,096` 字节、外置至 `artifacts/` 或超限时 MUST 省略 `rawArguments`，严禁发出被截断的残缺 JSON 或内部标记字符串，亦严禁内联工具大结果证据**）与 `schedule`（`{ batchRef, ack?: "running" | "queued", delivered?: boolean }`）；凡 `call:<callRef>` 发生状态、`dispatchStarted`、`interactionId`、`schedule.ack`、`schedule.delivered` 或错误变化提交时 MUST 派生推送 `tool` 事件；
   - **第 16 类事件 `usage`（步级实时 Token / Cache 用量）**：凡任意 `attempt:<requestRef>:<number>`（覆盖 `turn | sideband | probe | compaction | recall` 全用途，含不推进时间线游标的会计提交路径，且须为状态首次进入终态 `prevStatus !== newStatus`）提交至终态（`'succeeded' | 'failed' | 'cancelled' | 'interrupted'`）且五维计量字段（`input`、`output`、`cacheRead`、`cacheWrite`、`reasoning`）经非负安全整数过滤后至少存在 1 项合法值（接受 `0`，排除 `null`/布尔值）时，MUST 在日志追加成功且会话未关闭后零磁盘重读地派生 `{ type: "usage", commitSeq, conversationId, turnId?, requestRef, attempt, purpose, model, status, usage, finalFields? }`（其中 `finalFields` 为非空协议确认字段名子集数组，缺省或为空时省略）；若与 `turn_completed`/`turn_failed`/`turn_cancelled` 处于同一提交批次，MUST 排在终态 `turn_*` 事件之前交付；
4. 领域工具调用 `report_progress` 时推送有界瞬态进度 `tool_progress`（`summary` 摘要上限 512 个 Unicode 码点，零日志落盘；后台已交接任务在终结前调用 `report_progress` 继续沿原 `callRef` 推送），成对的上下文压缩起止通知 `compaction_started` 与 `compaction_settled`（凡已发出 `compaction_started` 即使被抢占取消也 MUST 成对发出 `compaction_settled`；`compaction_settled` 统一封闭 `status: 'committed' | 'noop' | 'failed' | 'cancelled'`、统一机器可读 `reason` 词表［`noop`: `no-units | already-covered | no-compact-span | no-net-token-reduction | cas-stale`；`failed`: `stop-length | invalid-json | invalid-spans | invalid-span-action | unknown-unit-id | non-contiguous-or-overlapping-span | incomplete-partition | empty-compact-summary | context-overflow | model-error`；`cancelled`: `cancelled`］及可选压缩模型终态停止原因 `stopReason?: string`），以及第 17 类瞬态重试通知 **`attempt_retry`**（仅在失败 `attempt:<requestRef>:k` 持久提交返回 `commitSeq` 且会话未关闭后、退避睡眠开始之前推送 `{ type: "attempt_retry", commitSeq, conversationId, turnId?, requestRef, purpose, model, failedAttempt, nextAttempt, maxAttempts, delayMs, code, hadDelta, details? }`，其中 `turnId` 仅在 `purpose === 'turn'` 时存在、非 `turn` 省略且非 `null`，`details` 经 `publicDiagnostics` 净化并在无值时省略且非 `null`，`hadDelta` 在非 `turn` 用途恒为 `false`；使宿主在 `hadDelta === false` 时展示重试进度、在 `hadDelta === true` 时丢弃 `failedAttempt` 的未落盘流式草稿缓冲；若该失败尝试携带部分 `usage`，`usage` 事件 MUST 先于 `attempt_retry` 交付）；
5. 对话有效工具池因 `server.updateSurface` 或 `session.setOverrides` 发生实质变化时，按对话推送有界瞬态事件 `tools_changed`（携带 `{ type: "tools_changed", conversationId, generation, overridesRev, addedGroups, removedGroups, disabledGroups, enabledGroups, addedTools, removedTools }`）；
6. 对话有效可见技能集（`liveCatalog ∩ profileAllowed`）因 `server.updateSurface`（含 `profiles` 权限变更）或 `SkillLoader` 重载发生规范描述符变化时，按受影响未关闭对话（含 `ephemeral`、不含 `closed`）推送有界瞬态事件 **`skills_changed`**（携带 `{ type: "skills_changed", conversationId, generation, addedSkills, removedSkills, updatedSkills }`，数组按 ASCII 排序，不含技能正文或宿主磁盘路径，计入统一 128 条 / 1 MiB 观察缓冲预算）；
7. 消费端落后超出有界观察缓冲（最多 128 条或 1 MiB）时，观察流 MUST 清空未交付缓冲并以结构化错误 `slow-observer`（503，携带 `details: { constraint: "observation", lastCommitSeq }`）显式结流，严禁静默丢弃事件；会话正常关闭或静止删除时清空缓冲并干净结束流。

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

### Requirement: 惰性前缀冷开与可重算衍生索引

三语言运行时 SHALL 在完全复用 `SESSION_SCHEMA_VERSION = 6` 的前提下，允许通过会话目录下的可丢弃衍生索引（具体磁盘编码与代际轮换策略由各语言原生规格定义）支撑与工作集大小成正比的惰性前缀冷开，并严格遵守以下可观察不变量：
- **唯一权威源与 100% 可丢弃自愈**：主日志与内容寻址附件仍是唯一持久化事实源；删除、截断或篡改衍生索引目录时，可写打开 MUST 静默丢弃失效索引并回退至流式完整重放（在后续提交或关闭时重建），只读路径 MUST 零修改回退，所有公开查询结果（含冻结分支查询）逐字节等价；
- **有界按需读取与篡改必检**：当有效衍生索引可用时，冷开与常规查询 MUST 仅增量读取索引覆盖边界之后的尾部并按需浅读取目标消息记录（单条消息读取有界且不递归展开历史冻结请求正文），且每条按需读取的日志记录均须通过完整性校验（发现主日志盘面篡改立即返回 `503 corrupt-session`，严禁静默返回篡改内容或触发进程崩溃）；
- **日常高频读取与增量提交免全历史物化**：`usage()`、`pointReady()`、`activity()`、`watch()`、`recover()`（无未配对调用时）、冷 `deleteSession()`、`postEvent()`、`messageSummaries()`、`artifactSource()` 与 `updateSurface` 活跃分支引用预检均不得强制全量物化历史消息或工具正文；正常提交事务采用增量校验。

#### Scenario: 含数百条历史消息与 responseRef 的大会话暖冷开仅物化工作集且删除索引后结果逐字节等价
- **WHEN** 已关闭的 `v6` 会话包含 100+ 轮带外置大响应正文的历史消息且已生成衍生索引，先执行暖 `openSession` 并依次查询 `view()`、`usage()`、`activity()`、`messageSummaries()` 与 `messagesPage({ mode: 'latest', limit: 1 })`；再关闭会话、物理删除衍生索引目录后重新冷开并执行相同查询
- **THEN** 暖冷开不扫描已索引历史正文且 `messagesPage(limit=1)` 读取有界；删除衍生索引后冷开平滑回退且全部公开查询结果与暖冷开逐字节一致

#### Scenario: 索引校验拦截盘面中段篡改且按需读取即时报 503 corrupt-session
- **WHEN** 已建立热索引的会话在其主日志前缀中段某历史消息行被人为篡改字节（保持文件长度不变）后尝试按需读取该消息
- **THEN** 校验层或按需读取的完整性核验立即拒绝并返回结构化 `503 corrupt-session`，严禁静默返回篡改内容或触发进程崩溃

### Requirement: 非阻塞异步冷开、分叉与摘要扫描

三语言异步 `AgentServer` 的 `openSession`、`forkSession`、`inspectSession` 与 `listSessionSummaries` SHALL 以不阻塞宿主异步事件循环/调度线程的方式执行潜在耗时的大文件读取、索引校验、日志重放与附件复制（具体异步卸载或非阻塞 I/O 实现机制由各语言原生规格定义）：
- **零持锁跨挂起点与源会话分叉保护**：严禁在持有服务器级或会话级同步互斥锁期间执行阻塞磁盘 I/O 或跨异步挂起点；`forkSession` 在复制源日志前缀切片期间 MUST 保护源会话不被并发 `deleteSession(sourceId)` 删除；
- **并发双开收敛与严格取消安全**：对同一 `sessionId` 的并发 `openSession` 须经每会话排他门禁协调并幂等返回同一个活跃 `Session` 句柄，且与并发 `deleteSession`、`updateSurface` 零 TOCTOU 竞态；若调用方在 `openSession` 或 `forkSession` 执行期间取消/丢弃异步任务，底层已获取的存储排他锁与日志句柄 MUST 在释放该会话排他门禁前原子关闭释放（绝不提前释放门禁导致紧随其后的重开撞锁报 `409 session-already-open`，亦不泄漏孤儿会话句柄）。

#### Scenario: 并发双开与中途取消不阻塞异步事件循环且零锁泄漏
- **WHEN** 在 `lockScope: 'session'` 下对同一较大历史会话并发发起多个 `openSession(sid)`，同时在另一异步任务上对另一会话发起 `openSession(sid2)` 并在中途取消该任务，随后立即正常打开 `sid2`
- **THEN** `sid` 的并发调用均幂等获得同一活跃句柄；取消 `sid2` 后完成关闭句柄与释放会话锁才解除排他门禁，紧随其后的 `openSession(sid2)` 稳定成功且绝不报 `session-already-open` 或死锁

### Requirement: 容错会话摘要枚举与无锁只读会话检视
`AgentServer` SHALL 提供异步只读枚举入口 `listSessionSummaries()` 与 100% 无锁只读检视入口 `inspectSession(sessionId)`（各语言按惯例命名；服务关闭后调用报 `503 server-closed`；同时支持 `'per-session-dir'` 与 `'flat'` 布局），二者均 MUST 不获取任何存储排他锁（无论 `volume` 或 `session` 锁粒度）、不创建或修改锁文件、不修剪残缺尾行、不写入或删除衍生索引：
- **`listSessionSummaries()`**：按 `sessionId` 升序枚举已配置会话存储目录下的候选会话并返回逐项容错的 `SessionSummary[]`（`{ sessionId, status: 'ok' | 'unsupported_schema' | 'corrupt', isOpen, schemaVersion?, createdAt?, updatedAt?, rootProfileId?, foregroundConversationId?, messageCount?, conversationCount?, metadata?, errorCode? }`）：
  - 当前 `AgentServer` 已打开的会话直读内存并返回 `isOpen: true`；
  - 未打开会话通过只读摘要快路径与尾部增量推进计算权威字段（含 `metadata` 覆盖/删空、`updatedAt` 活动分支逻辑时间戳最大值及分支切换后的准确计数），无衍生索引时回退只读流式扫描完整行；`isOpen` 严格表示当前 `AgentServer` 实例是否已打开该会话；
  - 单个会话目录为旧版 `schemaVersion !== 6` 返回 `status: 'unsupported_schema'`（`schemaVersion: found`, `errorCode: 'session-schema-unsupported'`，省略其余可选字段），单个会话损坏或目录名与权威 `session:meta.sessionId` 不符返回 `status: 'corrupt'`（`errorCode: 'corrupt-session'`，省略其余可选字段），绝不导致整表失败；枚举期间并发被删除的目录静默跳过。
- **`inspectSession(sessionId)`**：返回独立时间点只读同步句柄 `SessionInspector`（不注册进活跃会话表；`server.close()` 等待在途 `inspectSession`/`listSessionSummaries` 完成，已返回的独立句柄自持只读句柄直至调用方 `close()`）：
  - 打开主日志一次并钉死截至最后一个完整换行符的已提交前缀快照（支持跨进程并发写删不阻塞），绝不因同名会话删除重建发生跨会话串读；不存在或大小写不敏感文件系统别名不匹配报 `404 session-not-found`，`schemaVersion !== 6` 报 `409 session-schema-unsupported { found, supported: 6 }`，已提交完整区域损坏报 `503 corrupt-session`；
  - 当目标会话正被同一或另一 OS 进程活跃写入（含末尾存在未写完的半行无换行字节或并发衍生索引轮换）时，MUST 无锁静默忽略未换行尾字节并基于已提交前缀建立一致快照；
  - 统一暴露同步只读方法 `view()`（返回统一 11 字段 `InspectorSessionView`）、`conversations()`、`branches()`、`turns(opts?)`（省略 `conversationId` 取目标分支 `foregroundConversationId`）、`messagesPage()`、`messageSummaries()`、`toolFacts(opts?)`（支持可选 `branchId` 与 `includeArguments`，省略 `conversationId` 取目标分支全部对话；Rust 经 `tool_facts_with_options` 提供非破坏性选项扩展）、`toolFactsByRefs()`、`toolValue(callRef, opts?)`、`artifactSource(artifactRef, opts?)`、`readArtifact(artifactRef, opts?)`、`usage()`、`listSafePoints()` 及幂等 `close()`（关闭后再次调用任何读取方法返回 `503 session-closed`）。

#### Scenario: 混合正常、尾部变基、旧版 v5、损坏目录与并发删除时 listSessionSummaries 逐项容错
- **WHEN** 会话存储目录下同时存在已打开的 `s_open`、带热索引且尾部有 `setForeground`/`updateMetadata`/`rewind` 的已关闭 `s_tail`、无索引的 `s_noindex`、`schemaVersion = 5` 的 `s_old_v5` 以及坏 JSON 的 `s_corrupt`
- **THEN** `listSessionSummaries()` 零写锁零改盘返回全部 5 项按 `sessionId` 升序的摘要：`s_open`（`ok`, `isOpen: true`）、`s_tail` 与 `s_noindex`（`ok`, `isOpen: false` 且 `foregroundConversationId`/`messageCount`/`conversationCount`/`metadata`/`updatedAt` 精确一致）、`s_old_v5`（`unsupported_schema`, `schemaVersion: 5`）、`s_corrupt`（`corrupt`, `errorCode: 'corrupt-session'`）

#### Scenario: 活跃写入进程持锁运行并轮换索引且存在未换行半尾行时 inspectSession 无锁零副作用读取
- **WHEN** 进程 A 在 `lockScope: 'session'` 下持有会话 `s1` 锁、持续追加并触发衍生索引轮换（同时日志末尾存在未完成半行字节），进程 B 调用 `inspectSession('s1')`
- **THEN** 进程 B 不抢锁、不修尾、不写衍生索引且不受旧索引轮换影响即成功打开钉死快照，可通过 `view()`、`branches()`、`turns()`、`messagesPage()`、`messageSummaries()`、`toolFacts()`、`toolFactsByRefs()`、`toolValue()`、`artifactSource()`、`readArtifact()`、`usage()` 读取全部已完整提交事实且进程 A 写入与后续删除丝毫不受干扰

#### Scenario: 宿主仅凭 SessionInspector 完整导出多分支轨迹与多媒体产物而零直读 journal.jsonl 或 artifacts/
- **WHEN** 会话完成多轮含大工具结果（`> 8 KiB`）、`p1.` 续读展示文本与外置多模态图片（`> 8 KiB` `.bin`）后执行 `rewind` 形成 2 条分支；宿主在另一只读句柄调用 `inspectSession(sid)` 并依次调用 `branches()`、`turns({ branchId })`、`messagesPage({ branchId })`、`toolFacts({ branchId })`、`artifactSource(ref, { branchId })` 与 `readArtifact(ref, { branchId, offset, limit })`
- **THEN** 无需触碰任何内部磁盘文件即可完整重建两条分支的拓扑、轮次、消息、工具证据与逐字节验签的 `.json`/`.bin`/`p1.` 产物切片及一致溯源；对未引用哈希或跨分支产物，`artifactSource` 返 `null`/`None`、`readArtifact` 返 `404 artifact-not-found`，对文件被篡改的已引用产物 `readArtifact` 返 `503 artifact-unavailable`

### Requirement: 面向宿主的受控只读产物分片读取（readArtifact）
`Session` 与 `SessionInspector` SHALL 同步暴露面向宿主的受控只读产物读取接口 `readArtifact(artifactRef, options?)`（Python/Rust `read_artifact`），使宿主在零直读内部产物目录的前提下安全还原工具证据、大参数、响应正文、续读文本与外置多模态图片二进制：
- **输入与有界分片校验**：`artifactRef` 仅接受 `p1.<64-hex>` 或裸 `<64-hex>`（任何路径分隔符、相对路径或非法格式立即报 `400 invalid-arguments`）；`options` 支持可选 `branchId`（默认当前活动分支，未知返 `404 branch-not-found`）、`offset`（字节偏移，默认 `0`，`< 0` 报 `400`）与 `limit`（单次返回字节上限，默认 `1,048,576`［1 MiB］，范围 `1..=20,971,520`［20 MiB］，越界报 `400`）；
- **确定性分支归属、解析优先级、碰撞决胜序与先验签后切片守卫**：MUST 验证 `artifactRef` 确由目标分支内已提交记录引用（不含未提交/排队指令附件）：
  1. `p1.<64-hex>` 严格字面匹配目标分支可见工具调用的 `continuation.p1`（多调用碰撞取最早提交序号与批次内序号），还原续读文本产物（`kind: 'text'`，校验内容 SHA-256，溯源 `source.kind = 'tool_continuation'`）；
  2. 裸 `<64-hex>` 按严格子层确定顺序与跨语言一致决胜序匹配（禁止依赖无序哈希表迭代）：
     - (a1) 分支可见工具证据产物（`tool_evidence`，`kind: 'json'`）→ (a2) 分支可见外置原始工具参数产物（`tool_arguments`，`kind: 'json'`）→ (a3) 分支可见已解析执行参数产物（`tool_prepared`，`kind: 'json'`），各子层按最早提交序号与批次内序号决胜；
     - (b) 分支可见外置模型响应正文产物（合并时间线与会计可见请求后按最早 `(commitSeq ASC, requestRef ASCII ASC)` 决胜，`kind: 'json'`，溯源 `source.kind = 'response_body'`）；
     - (c) 分支可见工具续读产物摘要（最早提交序号与批次内序号，`kind: 'text'`，溯源 `source.kind = 'tool_continuation'`）；
     - (d1) 分支可见工具回执外置图片产物（最早提交序号与批次内序号，`tool_image`，`kind: 'binary'`）优先于 (d2) 分支可见消息外置图片产物（最早 `(conversationId ASCII ASC, messageIndex ASC)`，`message_image`，`kind: 'binary'`，仅真实外置 `.bin` 产物引用，严禁将 `<= 8 KiB` 内联图片 `sha256` 误判为磁盘外置产物）；
  - 不属于目标分支的孤儿文件或未知哈希 MUST 返回 `404 artifact-not-found`；
  - 归属校验通过后，无论 `offset` 是否 `>= totalBytes` 或文件为空，MUST 先检查非符号链接普通文件并校验整文件 SHA-256（缺失、为符号链接或哈希失配一律返回 `503 artifact-unavailable`），通过后再应用 `offset`/`limit` 切片；
- **统一返回结构（`ArtifactSlice`）**：返回 `{ artifactRef, sha256, kind: 'json' | 'text' | 'binary', bytes, offset, totalBytes, done, source }`，其中 `source` 为与 `artifactSource` 完全一致的确定性溯源元数据；当 `offset >= totalBytes` 时返回空字节与 `done: true`，否则返回 `raw[offset .. min(offset + limit, totalBytes)]` 与 `done = (offset + bytes.length >= totalBytes)`。

#### Scenario: readArtifact 按分支归属与 SHA-256 分片读取三类产物并拒绝孤儿文件、越权分支与内联图片误报
- **WHEN** 分支 A 含外置 `.bin` 图片 `imgRef`（由工具返回）、内联 `<= 8 KiB` 图片（仅 `sha256` 无 `.bin`）、工具大证据 `evRef`、响应正文 `respRef`、续读产物 `p1Ref` 与目录内孤立垃圾文件 `<orphanHex>.json`；随后 `rewind` 至早于上述产物的安全点形成分支 B；宿主分别在分支 A 与分支 B 调用 `readArtifact`
- **THEN** 分支 A 按 `offset`/`limit` 分片精确读出 `imgRef`（`kind: 'binary'`, `source.kind: 'tool_image'`）、`evRef`（`kind: 'json'`, `source.kind: 'tool_evidence'`）、`respRef`（`kind: 'json'`, `source.kind: 'response_body'`）与 `p1Ref`（`kind: 'text'`, `source.kind: 'tool_continuation'`）且 SHA-256 验证通过；读取内联图片 `sha256`、孤立垃圾文件 `<orphanHex>` 或在分支 B 读取分支 A 产物均返回 `404 artifact-not-found`；篡改磁盘 `evRef` 字节后即使传入 `offset >= totalBytes` 亦返回 `503 artifact-unavailable`

### Requirement: 零磁盘 I/O 的产物溯源只读查询（artifactSource）
`Session` 与 `SessionInspector` SHALL 同步暴露纯内存只读产物溯源查询接口 `artifactSource(artifactRef, options?)`（Python/Rust `artifact_source`），供宿主在不打开磁盘产物文件、不执行整文件 SHA-256 计算、不改动面向模型 `read_artifact` 工具回执的前提下，O(1) 反查任意分支归属产物的生产者信息：
- **校验与生命周期**：已关闭句柄报 `503 session-closed`；`artifactRef` 非法格式报 `400 invalid-arguments`；未知 `branchId` 报 `404 branch-not-found`；不属于目标分支的合法引用返回 `null`/`None`（不触发磁盘读）；
- **统一解析规则与零盘读不变量**：复用与 `readArtifact` 完全一致的分支归属与确定性解析优先级，仅从已加载的内存元数据状态解析，**SHALL NOT 打开任何磁盘产物文件或触发主日志历史正文读取**；
- **确定性 `ArtifactSource` 结构**：
  - `tool_continuation` / `tool_evidence` / `tool_arguments` / `tool_prepared` / `tool_image`：`{ artifactRef, sha256, contentKind, kind, callRef, toolName, conversationId, turnId? }`；
  - `response_body`：`{ artifactRef, sha256, contentKind: 'json', kind: 'response_body', requestRef, conversationId, turnId?, model, purpose }`；
  - `message_image`：`{ artifactRef, sha256, contentKind: 'binary', kind: 'message_image', conversationId, turnId?, messageIndex, role, callRef?, toolName? }`。

#### Scenario: 宿主对 p1 续读引用调用 artifactSource 零盘读还原来源工具与调用标识，且跨分支隔离
- **WHEN** 分支 A 中 `bash` 工具产生大输出 `p1.<sha256>`（与 `load_skill` 产生大技能溢出 `p1.<sha256>`），随后 `rewind` 形成不含该调用的分支 B，且宿主删除底层磁盘产物文件以验证零盘读
- **THEN** 在分支 A 调用 `artifactSource(p1Ref)` 零磁盘访问立即返回 `{ artifactRef: p1Ref, sha256, contentKind: 'text', kind: 'tool_continuation', callRef, toolName: 'bash', conversationId, turnId }`（即使磁盘文件已缺失也不报 `503`）；在分支 B 调用返回 `null`/`None`；对非法格式报 `400 invalid-arguments`，对未知 `branchId` 报 `404 branch-not-found`
