## MODIFIED Requirements

### Requirement: 消息分页的公开形状

消息分页结果 SHALL 在保留既有顺序游标分页能力的同时，在 `Session`、`ConversationHandle` 与只读 `SessionInspector` 上统一提供**索引化范围分页 `messagesPage`** 与**轻量大纲目录 `messageSummaries`**（各语言按惯例命名）：
- **`messagesPage`** 支持四种互斥索引定位查询：`latest`（`{ limit }`）、`before`（`{ index, limit }`）、`after`（`{ index, limit }`）与 `around`（`{ index, before, after }`），并支持可选 `branchId`（缺省当前活动分支，不存在报 `404 branch-not-found`；三语言既有 `listSafePoints` 对未知 `branchId` 同步统一为 `404 branch-not-found`）、可选 `conversationId`（缺省取目标 `branchId` 分支视图下的 `foregroundConversationId`，按目标分支校验存在性，不存在报 `404 conversation-not-found`）与可选紧凑 UTF-8 JSON 字节上限 `maxBytes`（非法参数如 `limit` 越出 `1..=500`、`before`/`after` 越出 `0..=500`、负 `index` 或 `maxBytes < 1` 统一报 `400 invalid-arguments`）。返回 `MessagesPage`：`{ conversationId, branchId, commitSeq, totalMessages, items, hasOlder, hasNewer }`：
  - `items` MUST 恒按物理消息下标 `index` 严格升序排列，保留各自原始 `index`、角色（含一等公民原生运行事件 `role: "event"` 及其 `event`/`content`/`meta?`/`parts?`/`turnId?`/`requestId?`/`createdAt` 字段）、正文、工具声明批及完整配对字段（`tool` 消息恒具持久化 `callId`，不得依赖跨页扫描前序消息补齐），且 SHALL NOT 在消息页内重复内嵌关联工具事实副本（配对工具事实由正交 `toolFactsByRefs` 提供）；
  - 指定 `maxBytes` 时按紧凑 UTF-8 JSON 计量：`latest`/`before` 由新向旧填充后逆转为升序，`after` 由旧向新填充，`around` 优先装入锚点 `index` 再对称向外扩展且遇首条超限候选即刻终止（保证 `items` 恒为无空洞连续区间）；若窗口内至少存在 1 条消息且锚点最近的第 1 条消息自身已超出 `maxBytes`，MUST 仍返回该第 1 条消息并立即停止，防止零推进死循环；`hasOlder`/`hasNewer` 严格按唯一饱和算术边界公式判定；
  - 仅按需浅读取本页命中的消息记录（外置响应结果走浅水合，严禁递归展开历史冻结请求消息列表），SHALL NOT 为取单页触发目标对话全量历史消息物化。
- **`messageSummaries`** 支持可选 `branchId`、`conversationId`（按目标 `branchId` 解析缺省与存在性）、角色白名单 `roles`（`user | assistant | tool | event | system`，集合去重，非法角色报 `400 invalid-arguments`）、`cursor`（0-based 匹配偏移，默认 `0`，`cursor >= totalMatching` 返回空页）、`limit`（默认 `200`，范围 `1..=1000`）与 `maxPreviewChars`（默认 `160`，范围 `0..=512`），返回 `MessageSummaryPage`：`{ conversationId, branchId, commitSeq, totalMessages, totalMatching, items, nextCursor }`，每项为纯中性结构 `{ index, role, turnId, createdAt, hasToolCalls, toolCallCount, contentBytes, preview, event?, callRef?, name?, isError? }`（移除旧版 `synthetic: boolean`；`role === 'event'` 时携带规范事件名 `event` 与 ISO `createdAt`；`contentBytes` 仅计真实文本 UTF-8 字节，纯图片消息为 `0` 且 `preview` 源回退为 `"[image]"`；`preview` 按 Unicode 标量码点确定性截断；仅 `role === 'tool'` 时 `createdAt` 恒为 `null`；热索引命中时不得触发历史消息正文磁盘读取）。

工具回执消息的公开字段集 SHALL 继续保持完整配对身份（`callRef`、`callId`、`name`、`isError`），其余角色按既有字段集投影；既有顺序游标契约保持兼容不变。

#### Scenario: 末页与续读
- **WHEN** 读取方通过 `messagesPage({ mode: 'latest', limit: 20 })` 拉取最新一页，再以 `items[0].index` 调用 `before` 向上翻页，并调用 `around` 跳转到早期任意下标，且对包含超大单条消息的区间传入较小的 `maxBytes`
- **THEN** 每页 `items` 均严格按 `index` 升序、连续无空洞排列且 `hasOlder`/`hasNewer` 精确反映边界；连续翻页并集无遗漏无重叠等于完整可见历史；遇到单条超过 `maxBytes` 的消息仍保底返回该锚点消息而不陷入空页死循环；带外置响应结果的助手消息浅读取不触发历史冻结请求级联

#### Scenario: 轻量大纲分页零正文读取且跨语言按 Unicode 码点确定性截断
- **WHEN** 对话包含 300 条含多字节中文、4 字节 Emoji、原生 `role: 'event'` 运行事件与纯图片块的混合角色消息且热索引已就绪，调用方按 `roles: ['user', 'assistant', 'event']`、`limit: 50`、`maxPreviewChars: 24` 分页调用 `messageSummaries`
- **THEN** 返回精确匹配的子集与 `nextCursor`，`role: 'event'` 项携带 `event` 名称与非空 `createdAt`（不再携带 `synthetic`），纯图片消息 `contentBytes === 0` 且 `preview === '[image]'`，所有 `preview` 均严格不超过 24 个 Unicode 码点且无半截代理对/UTF-8 损坏，且全程不触发对历史消息正文的磁盘读取

### Requirement: 结构化服务错误
SDK 抛出的所有服务错误 SHALL 携带稳定的机器可读 `code`、统一 HTTP `status`、清晰 `message` 与可选 JSON 对象 `details`（按需包含 `sessionId`、`conversationId`、`tool`、`callRef`、`limit`、`actual` 或 `lastCommitSeq`，绝不泄漏宿主内部对象引用）；相同失败经编程异常、活动流事件与持久历史查询呈现时 MUST 保持一致的错误码与状态码语义（其中三语言跨包统一核心映射：`499 cancelled`、`409 deadlock-detected`、`400 conflicting-behaviors`、`400 invalid-settle-preset`、`400 self-target-forbidden`、`400 invalid-output`、`400 invalid-fallback-binding`、`409 invalid-reparent`、`409 reparent-cycle`、`409 max-depth-exceeded`、`403 profile-not-allowed`、`409 sideband-sealed`、`404 artifact-not-found`、`404 profile-not-found`、`404 background-task-not-found`、`409 not-paused`、`409 target-paused`、`409 effort-in-use`、`429 session-token-quota-reached`、`503 usage-overflow`、`409 session-schema-unsupported`）。

#### Scenario: 子对话越权取消兄弟对话时返回统一结构化错误码
- **WHEN** 对话 `A` 对非后代对话 `B` 调用取消并分别经工具回执与活动事件观测
- **THEN** 两处均稳定呈现 `not-descendant` 结构化约束诊断及对应 `conversationId`

### Requirement: 创建、打开与恢复各自明确
SDK SHALL 通过统一的 `Session` 入口区分 `createSession`、`openSession` 与显式 `recover` 操作，SHALL NOT 按 `generation`、`workflow`、`interactive` 或 `loop` 区分会话类型：
- `createSession` SHALL 原子初始化 `session:meta`、根 `Conversation`（`conversation:<rootId>`）并将 `foregroundConversationId` 指向根对话；同 `sessionId` 已存在时拒绝覆盖；
- `openSession` SHALL 加载已提交状态并返回只读与控制就绪的 `Session` 句柄，SHALL NOT 在后台隐式自动重跑中断前未完成的模型采样或外部工具调用；
- `recover` SHALL 显式扫描未收口的在途模型尝试、工具批次、委派记录，以及**已处于 `lifecycle === 'closed'` 但因有界分批关闭（`<= 512 KiB`）中途崩溃而残留的未结案工作**（含排队 `pending-directive:*`、`conv:<cid>:inbox:*`、运行中 `turn:*`/`call:*`/`attempt:*`、未结案 `delegation:*` 与待决 `interaction:*`），按确定性保守恢复规则使用零正文复制的紧凑取消墓碑与 `<= 512 KiB` 有界分批落盘收口全部残留工作，直至对话置于明确可查询、可安全点落盘（`pointReady() === true`）或可继续推进的边界状态。

#### Scenario: 打开中断后的会话不隐式发起外部调用
- **WHEN** 会话在模型采样、工具执行或大积压子树分批关闭中途崩溃退出，随后宿主调用 `openSession` 与显式 `recover()`
- **THEN** `openSession` 零外部调用地还原已提交快照；显式 `recover()` 按保守规则与 `<= 512 KiB` 有界分批扫清残留工作（含 `closed` 对话的未取消排队信箱/指令）直至 `pointReady() === true`

### Requirement: Session 实现依赖和显式重绑定
`Session` SHALL 采用 **`SESSION_SCHEMA_VERSION = 7`** 与收缩至**纯结构契约不变量**的实现指纹 descriptor `version = 7`：
- **活动分支统一 `seedProfileIds` 与 `boundModels`**：`seedProfileIds` 恒为 `{ rootProfileId } ∪ { 当前活动分支可见对话的 profileKey }`（含活动分支已关闭对话，不混入已 `rewind` 冷冻分支），`boundModels` 恒为 `{ p.models.default | p ∈ seedProfiles } ∪ { 当前活动分支对话经当前 bindingFallback 策略解析后的有效 activeBinding.model }`（不含尚未生效的排队指令模型，避免取消/回收排队输入导致假漂移）及其各自 `modelBindingHash`。仅哈希可达 Profile 的结构字段：核心静态工具结构定义（不含软文案 `description`/`usagePrompt`）、`toolPool`、完成门控结构（`mode`/`outputSchema`/`hasValidate`/`hasSettlePolicy`）、`retention`、`delegation` 结构开关（不含增量 `allowedProfiles` 与软开关 `allowConfigure`）、`toolScheduling`、`background`、`humanInteraction`（不含软超时 `askTimeoutMs`/`approvalTimeoutMs`）与 `taskBoard`；**显式剔除** `workspaceInstructions`、`profile.instructions`、`profile.instructionPresets`、`profile.knowledge`、`profile.limits`、`profile.context`、未使用的增量 `models.allowed`/`defaultEffort`/`maxOutputTokens`、增量 `settlePresets`/`maxSettleBounces`、`server.skills` 与动态 `toolGroups`；
- **原子绑定对账、`rebind` 回落与 `rewind` 门禁**：首次在活动分支引入新 `profileKey`、任意原子提交变更了 `activeBinding.model`（对称覆盖 `M1 -> M2` 与切回 `M2 -> M1`）且重算后 `nextHash !== currentAvailableHash`、或执行 `rewind(pointId)` 切换分支时，三语言 MUST 在同一原子事务内同步对账更新 `BINDING_KEY` 与 `currentAvailableHash`；在 `rebind()` 时若存在因模型移除或 `reasoningEfforts` 收窄而失效的已持久化 `(model, effort)` 绑定，在 `bindingFallback` 允许回落时于 `rebind()` 原子提交中**仅对未 `'closed'` 对话（`lifecycle !== 'closed'`）**物化更新对应 `conversation:<cid>.activeBinding` 并发射携带 `fallbackReason` 的 `conversation_binding` 事件（已 `'closed'` 对话保持持久化不可变，在 `extractActiveBranchImplementationSeeds`、`checkSessionReferentialIntegrity` 与只读 `conversation_ask`/`context` 中按同一策略内存解析；在 `'strict'` 或回调返回 `{ action: 'reject' }` 时按原契约以 `400 invalid-model` / `400 effort-not-allowed` 拒绝；回调非法报 `400 invalid-fallback-binding`）；`forkSession` 复制全部必填附件与 `continuation.digest` 产物文件（零 `skills.json` 复制），且历史 `p1.` 续读按字面值匹配不受新 `sessionId` 影响；
- **旧持久格式显式版本拒绝（零迁移层）**：`openSession`、`forkSession`、`inspectSession` 与未打开会话只读 `deleteSession` 在加载 `Journal` 后 MUST **最先校验 `session:meta.schemaVersion !== 7`**（覆盖 `< 7`［含 v6］与 `> 7`，严格早于任何 `conversation:*` 或 `msg:*` 解析），不匹配时立即以独立结构化错误 **`409 session-schema-unsupported`**（`details: { found, supported: 7 }`）明确拒绝，严禁误报 `503 corrupt-session`；
- **兼容判定公式与精确引用完整性守卫**：`compatible = (boundHash === availableHash) && referentialIntegrityOk`。修改软提示词、知识技能配置、软配额或增删改 `SkillLoader`/`HostSurface.skills` SHALL NOT 触发 `409 implementation-incompatible`；`openSession`、`recover` 与 `rebind` MUST 对活动分支对话及排队指令执行精确引用完整性校验（`profileKey ∈ surface.profiles`、非空 `activeBinding.instructionPreset ∈ profile.instructionPresets`、非空 `activeBinding.settlePreset ∈ profile.completion.settlePresets`，以及对失效 `(model, effort)` 依据 `bindingFallback` 裁决：`'strict'`/拒绝/非法回调置 `referentialIntegrityOk = false` 并在 `implementationInfo()` 暴露缺失诊断；`'fallback'`/合法自定义回落保持 `referentialIntegrityOk = true`）；
- **进程内显式热更新同步推进与冷重启门禁**：当 `server.updateSurface(...)` 导致结构指纹变化时，仅对更新前已 `compatible === true` 的已打开会话同步推进 `BINDING_KEY`（冷开已漂移会话不被洗白，仍须静止边界显式 `rebind`）。

#### Scenario: 会话静止边界执行显式 rebind 后无缝接纳新轮次
- **WHEN** 宿主冷重启并升级核心工具结构定义导致指纹变化，确认会话静止后调用 `rebind` 并传入匹配的 `expectedCommitSeq`
- **THEN** 绑定指纹原子更新，历史已提交记录保持不变，后续新输入按新绑定正常执行

#### Scenario: 动态 MCP 组离线重启保持兼容，进程内核心热更同步落盘不自锁且不洗白冷开漂移会话，v0.7 旧日志报 409 session-schema-unsupported
- **WHEN** 用例 A：会话 S1 含 `mcp:github` 跑完一轮后重启且未加载 `mcp:github` 冷开；用例 B：空闲且 `compatible: true` 的 S2 经历核心结构 `updateSurface` 变更后直接提交新轮次并重启，而冷开已 `compatible: false` 的 S3 同时在场；用例 C：尝试打开 `schemaVersion !== 7` 的旧日志（如 v6、v5、v4）
- **THEN** 用例 A 中 S1 保持 `compatible: true`；用例 B 中 S2 的 `BINDING_KEY` 同步落盘、提交与重启均保持 `compatible: true`，而 S3 保持 `compatible: false` 不被洗白；用例 C 在 `openSession`/`forkSession`/`inspectSession`/冷 `deleteSession` 均明确返回 `409 session-schema-unsupported`（`supported: 7`）

#### Scenario: 软内容与技能增量更新冷开零 409，rewind+spawn 保持活动分支一致，结构/已绑定模型/在用预设漂移仍精确拦截
- **WHEN** 会话 S1 绑定 `instructionPreset: 'strict'`、经 `Directive` 切换至 `models.allowed` 中非默认模型 `M2`、在安全点 P1 后派生子对话再 `rewind(P1)` 派生另一子对话；重启后版本 A 经 `SkillLoader` 增删改技能、修改 `instructions`/`workspaceInstructions`/`limits` 并新增 `models.allowed` 与 `delegation.allowedProfiles`；版本 B 更改 `M2` 的 provider `endpoint`、修改核心工具 `parameters` Schema 或删除 `strict` 预设
- **THEN** 版本 A 冷开 S1 保持 `compatible: true` 且可直接继续推进（`rewind` + `spawn` 不误报 409）；版本 B 冷开 S1 精确标记 `compatible: false`（删除 `strict` 时 `rebind` 返回 `400 invalid-instruction-preset`）

### Requirement: Session 活动投影与范围观察
`Session` SHALL 提供同步活动快照查询与统一的有界事件流订阅 `watch`，支持按整会话或指定 `conversationId` 过滤观察以下 **18 类事件族**，且观察读取无需传入任何业务主体鉴权参数：
1. 订阅建立首帧立即推送当前已提交边界 `commitSeq` 的 `snapshot` 活动快照（其中每个对话活动项包含 `model: string`、非空生效推理强度时的可选 `effort?: string`、`activeHeadline: string | null` 及可选 `taskBoard` 进度计数摘要）；
2. 模型流式采样期间推送瞬态增量预览 `delta`（三语言统一携带 `{ type: "delta", conversationId, turnId, requestRef, attempt, kind: "text" | "reasoning", blockIndex, text, sequence }`，每次尝试 `sequence` 从 `1` 递增；自定义协议省略 `blockIndex` 时运行时按同尝试 `(lastKind, blockIndex)` 自动补齐非负整数，忽略空文本分片）；
3. 持久边界提交时推送轮次事件（`turn_started`、`turn_completed`、`turn_failed`［三语言统一在顶层透出经白名单净化的可选 `details` 且缺省时省略非 `null`，Python/Rust 同时保留 `error.details`］、`turn_cancelled`）、对话状态与 11 相位跃迁（`conversation_state`）、**第 18 类事件对话绑定变更（`conversation_binding`）**、工具状态变更（`tool`）、步级模型用量事件（`usage`）、人工交互单变更（`interaction`）以及对话任务黑板变更（`task_board`，携带 `{ type: "task_board", conversationId, commitSeq, rev, activeHeadline, summary, items }`）：
   - **第 18 类事件 `conversation_binding`（实时绑定变更）**：凡持久提交实际改变了已存在对话（非新创建对话）的有效绑定三元组 `(effectiveModel, effectiveEffort, effectiveMaxOutputTokens)`（覆盖 `conversations.configure()` 立即生效、`BoundaryCommit` 吸收排队配置、`directive()` 改绑定、`followUp` 纯配置排空，以及由 `bindingFallback` 触发的自动回落写回［`directive`/`configure`/`BoundaryCommit`/`drainNextFollowUp`/`rewind`/`rebind`］），MUST 派生推送 1 条 `{ type: "conversation_binding", commitSeq, conversationId, model, effort?, maxOutputTokens?, changedFields, fallbackReason? }`（`changedFields` 为按 ASCII 升序排列的非空子集 `["effort" | "maxOutputTokens" | "model"]`；`effort` 与 `maxOutputTokens` 为 `null` 或未设置时省略；仅当本次变更由 `bindingFallback` 触发时附带可选 `fallbackReason: "effort-unsupported" | "model-unavailable"`，非回落变更省略该键；不复用 `conversation_state`）；
   - **`tool` 事件有界完整契约**：统一包含 `type: "tool"`、`commitSeq`、`conversationId`、`turnId`、`requestId`、`callRef`、可选 `callId`、`name`、`status`（`'running' | 'succeeded' | 'failed' | 'not-executed' | 'backgrounded'`）、`dispatchStarted`，以及按需附带的 `interactionId`、`errorCode`、`error`、`effectUncertain`、`argumentsBytes`、`argumentsOversized`、`rawArguments`（仅当原始参数内联且非内部外置/超限标记且 UTF-8 字节长度 `<= 4,096` 时附带）与 `schedule`；
   - **第 16 类事件 `usage`（步级实时 Token / Cache 用量）**：凡任意 `attempt:<requestRef>:<number>`（覆盖 `turn | sideband | probe | compaction | recall` 全用途，含不推进时间线游标的会计提交路径，且须为状态首次进入终态 `prevStatus !== newStatus`）提交至终态（三语言统一封闭三终态 `'succeeded' | 'failed' | 'cancelled'`）且五维计量字段经非负安全整数过滤后至少存在 1 项合法值（接受 `0`，排除 `null`/布尔值）时，MUST 在日志追加成功且会话未关闭后零磁盘重读地派生 `{ type: "usage", commitSeq, conversationId, turnId?, requestRef, attempt, purpose, model, status, usage, finalFields? }`；若与 `turn_completed`/`turn_failed`/`turn_cancelled` 处于同一提交批次，MUST 排在终态 `turn_*` 事件之前交付；
4. 领域工具调用 `report_progress` 时推送有界瞬态进度 `tool_progress`，成对推送 `compaction_started` 与 `compaction_settled`（统一封闭 `status` 与 `reason` 词表，包含 `'compaction-input-too-large'`），以及第 17 类瞬态重试通知 **`attempt_retry`**；
5. 对话有效工具池因 `server.updateSurface` 或 `session.setOverrides` 发生实质变化时，按对话推送有界瞬态事件 `tools_changed`；
6. 对话有效可见技能集（`liveCatalog ∩ profileAllowed`）因 `server.updateSurface` 或 `SkillLoader` 重载发生规范描述符变化时，按受影响未关闭对话推送有界瞬态事件 **`skills_changed`**；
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

三语言运行时 SHALL 在 `SESSION_SCHEMA_VERSION = 7` 下，允许通过会话目录下的可丢弃衍生索引（具体磁盘编码与代际轮换策略由各语言原生规格定义，侧车元数据同步索引 `role: "event"` 的 `event` 字段及 `AttemptMeta` 的可空五维用量与 `finalFields`）支撑与工作集大小成正比的惰性前缀冷开，并严格遵守以下可观察不变量：
- **唯一权威源与 100% 可丢弃自愈**：主日志与内容寻址附件仍是唯一持久化事实源；删除、截断或篡改衍生索引目录时，可写打开 MUST 静默丢弃失效索引并回退至流式完整重放（在后续提交或关闭时重建），只读路径 MUST 零修改回退，所有公开查询结果（含冻结分支查询与 `usage()`）逐字节等价；
- **有界按需读取与篡改必检**：当有效衍生索引可用时，冷开与常规查询 MUST 仅增量读取索引覆盖边界之后的尾部并按需浅读取目标消息记录（单条消息读取有界且不递归展开历史冻结请求正文），且每条按需读取的日志记录均须通过完整性校验（发现主日志盘面篡改立即返回 `503 corrupt-session`，严禁静默返回篡改内容或触发进程崩溃）；
- **日常高频读取与增量提交免全历史物化**：`usage()`、`pointReady()`、`activity()`、`watch()`、`recover()`（无未配对调用时）、冷 `deleteSession()`、`postEvent()`、`messageSummaries()`、`artifactSource()` 与 `updateSurface` 活跃分支引用预检均不得强制全量物化历史消息或工具正文；正常提交事务采用增量校验。

#### Scenario: 含数百条历史消息与 responseRef 的大会话暖冷开仅物化工作集且删除索引后结果逐字节等价
- **WHEN** 已关闭的 `v7` 会话包含 100+ 轮带外置大响应正文的历史消息且已生成衍生索引，先执行暖 `openSession` 并依次查询 `view()`、`usage()`、`activity()`、`messageSummaries()` 与 `messagesPage({ mode: 'latest', limit: 1 })`；再关闭会话、物理删除衍生索引目录后重新冷开并执行相同查询
- **THEN** 暖冷开不扫描已索引历史正文且 `messagesPage(limit=1)` 读取有界；删除衍生索引后冷开平滑回退且全部公开查询结果与暖冷开逐字节一致

#### Scenario: 索引校验拦截盘面中段篡改且按需读取即时报 503 corrupt-session
- **WHEN** 已建立热索引的会话在其主日志前缀中段某历史消息行被人为篡改字节（保持文件长度不变）后尝试按需读取该消息
- **THEN** 校验层或按需读取的完整性核验立即拒绝并返回结构化 `503 corrupt-session`，严禁静默返回篡改内容或触发进程崩溃

### Requirement: 容错会话摘要枚举与无锁只读会话检视
`AgentServer` SHALL 提供异步只读枚举入口 `listSessionSummaries()` 与 100% 无锁只读检视入口 `inspectSession(sessionId)`（各语言按惯例命名；服务关闭后调用报 `503 server-closed`；同时支持 `'per-session-dir'` 与 `'flat'` 布局），二者均 MUST 不获取任何存储排他锁（无论 `volume` 或 `session` 锁粒度）、不创建或修改锁文件、不修剪残缺尾行、不写入或删除衍生索引：
- **`listSessionSummaries()`**：按 `sessionId` 升序枚举已配置会话存储目录下的候选会话并返回逐项容错的 `SessionSummary[]`（`{ sessionId, status: 'ok' | 'unsupported_schema' | 'corrupt', isOpen, schemaVersion?, createdAt?, updatedAt?, rootProfileId?, foregroundConversationId?, messageCount?, conversationCount?, metadata?, errorCode? }`）：
  - 当前 `AgentServer` 已打开的会话直读内存并返回 `isOpen: true`；
  - 未打开会话通过只读摘要快路径与尾部增量推进计算权威字段，无衍生索引时回退只读流式扫描完整行；`isOpen` 严格表示当前 `AgentServer` 实例是否已打开该会话；
  - 单个会话目录为 `schemaVersion !== 7`（含旧版 v6/v5）返回 `status: 'unsupported_schema'`（`schemaVersion: found`, `errorCode: 'session-schema-unsupported'`，省略其余可选字段），单个会话损坏或目录名与权威 `session:meta.sessionId` 不符返回 `status: 'corrupt'`（`errorCode: 'corrupt-session'`，省略其余可选字段），绝不导致整表失败；枚举期间并发被删除的目录静默跳过。
- **`inspectSession(sessionId)`**：返回独立时间点只读同步句柄 `SessionInspector`（不注册进活跃会话表；`server.close()` 等待在途 `inspectSession`/`listSessionSummaries` 完成，已返回的独立句柄自持只读句柄直至调用方 `close()`）：
  - 打开主日志一次并钉死截至最后一个完整换行符的已提交前缀快照（支持跨进程并发写删不阻塞），绝不因同名会话删除重建发生跨会话串读；不存在或大小写不敏感文件系统别名不匹配报 `404 session-not-found`，`schemaVersion !== 7` 报 `409 session-schema-unsupported { found, supported: 7 }`，已提交完整区域损坏报 `503 corrupt-session`；
  - 当目标会话正被同一或另一 OS 进程活跃写入时，MUST 无锁静默忽略未换行尾字节并基于已提交前缀建立一致快照；
  - 统一暴露同步只读方法 `view()`、`conversations()`、`branches()`、`turns(opts?)`、`messagesPage()`、`messageSummaries()`、`toolFacts(opts?)`、`toolFactsByRefs()`、`toolValue(callRef, opts?)`、`artifactSource(artifactRef, opts?)`、`readArtifact(artifactRef, opts?)`、`usage(opts?)`（支持 `conversationId`/`turnId`/`purpose` 过滤与完整 `usage-statistics@0.4.0` 结构）、`listSafePoints()` 及幂等 `close()`（关闭后再次调用任何读取方法返回 `503 session-closed`）。

#### Scenario: 混合正常、尾部变基、旧版 v5、损坏目录与并发删除时 listSessionSummaries 逐项容错
- **WHEN** 会话存储目录下同时存在已打开的 `s_open`、带热索引且尾部有 `setForeground`/`updateMetadata`/`rewind` 的已关闭 `s_tail`、无索引的 `s_noindex`、`schemaVersion = 6` 或 `5` 的 `s_old` 以及坏 JSON 的 `s_corrupt`
- **THEN** `listSessionSummaries()` 零写锁零改盘返回全部 5 项按 `sessionId` 升序的摘要：`s_open`（`ok`, `isOpen: true`）、`s_tail` 与 `s_noindex`（`ok`, `isOpen: false` 且 `foregroundConversationId`/`messageCount`/`conversationCount`/`metadata`/`updatedAt` 精确一致）、`s_old`（`unsupported_schema`, `schemaVersion: found`）、`s_corrupt`（`corrupt`, `errorCode: 'corrupt-session'`）

#### Scenario: 活跃写入进程持锁运行并轮换索引且存在未换行半尾行时 inspectSession 无锁零副作用读取
- **WHEN** 进程 A 在 `lockScope: 'session'` 下持有会话 `s1` 锁、持续追加并触发衍生索引轮换（同时日志末尾存在未完成半行字节），进程 B 调用 `inspectSession('s1')`
- **THEN** 进程 B 不抢锁、不修尾、不写衍生索引且不受旧索引轮换影响即成功打开钉死快照，可通过 `view()`、`branches()`、`turns()`、`messagesPage()`、`messageSummaries()`、`toolFacts()`、`toolFactsByRefs()`、`toolValue()`、`artifactSource()`、`readArtifact()`、`usage()` 读取全部已完整提交事实且进程 A 写入与后续删除丝毫不受干扰

#### Scenario: 宿主仅凭 SessionInspector 完整导出多分支轨迹与多媒体产物而零直读 journal.jsonl 或 artifacts/
- **WHEN** 会话完成多轮含大工具结果（`> 8 KiB`）、`p1.` 续读展示文本与外置多模态图片（`> 8 KiB` `.bin`）后执行 `rewind` 形成 2 条分支；宿主在另一只读句柄调用 `inspectSession(sid)` 并依次调用 `branches()`、`turns({ branchId })`、`messagesPage({ branchId })`、`toolFacts({ branchId })`、`artifactSource(ref, { branchId })` 与 `readArtifact(ref, { branchId, offset, limit })`
- **THEN** 无需触碰任何内部磁盘文件即可完整重建两条分支的拓扑、轮次、消息、工具证据与逐字节验签的 `.json`/`.bin`/`p1.` 产物切片及一致溯源；对未引用哈希或跨分支产物，`artifactSource` 返 `null`/`None`、`readArtifact` 返 `404 artifact-not-found`，对文件被篡改的已引用产物 `readArtifact` 返 `503 artifact-unavailable`

### Requirement: 零磁盘 I/O 的产物溯源只读查询（artifactSource）
`Session` 与 `SessionInspector` SHALL 同步暴露纯内存只读产物溯源查询接口 `artifactSource(artifactRef, options?)`（Python/Rust `artifact_source`），供宿主在不打开磁盘产物文件、不执行整文件 SHA-256 计算、不改动面向模型 `read_artifact` 工具回执的前提下，O(1) 反查任意分支归属产物的生产者信息：
- **校验与生命周期**：已关闭句柄报 `503 session-closed`；`artifactRef` 非法格式报 `400 invalid-arguments`；未知 `branchId` 报 `404 branch-not-found`；不属于目标分支的合法引用返回 `null`/`None`（不触发磁盘读）；
- **统一解析规则与零盘读不变量**：复用与 `readArtifact` 完全一致的分支归属与确定性解析优先级，仅从已加载的内存元数据状态解析，**SHALL NOT 打开任何磁盘产物文件或触发主日志历史正文读取**；
- **确定性 `ArtifactSource` 结构**：
  - `tool_continuation` / `tool_evidence` / `tool_arguments` / `tool_prepared` / `tool_image`：`{ artifactRef, sha256, contentKind, kind, callRef, toolName, conversationId, turnId? }`；
  - `response_body`：`{ artifactRef, sha256, contentKind: 'json', kind: 'response_body', requestRef, conversationId, turnId?, model, purpose }`；
  - `message_image`：`{ artifactRef, sha256, contentKind: 'binary', kind: 'message_image', conversationId, turnId?, messageIndex, role, callRef?, toolName? }`（其中 `role` 覆盖 `'user' | 'assistant' | 'tool' | 'event'`，支持持久化 `tool_scheduling_results` 等事件外置图片溯源）。

#### Scenario: 宿主对 p1 续读引用调用 artifactSource 零盘读还原来源工具与调用标识，且跨分支隔离
- **WHEN** 分支 A 中 `bash` 工具产生大输出 `p1.<sha256>`（与 `load_skill` 产生大技能溢出 `p1.<sha256>`），随后 `rewind` 形成不含该调用的分支 B，且宿主删除底层磁盘产物文件以验证零盘读
- **THEN** 在分支 A 调用 `artifactSource(p1Ref)` 零磁盘访问立即返回 `{ artifactRef: p1Ref, sha256, contentKind: 'text', kind: 'tool_continuation', callRef, toolName: 'bash', conversationId, turnId }`（即使磁盘文件已缺失也不报 `503`）；在分支 B 调用返回 `null`/`None`；对非法格式报 `400 invalid-arguments`，对未知 `branchId` 报 `404 branch-not-found`
