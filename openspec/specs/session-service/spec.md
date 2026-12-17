# session-service Specification

共同 Schema：`session-service@1.4.0`。整体版本对应关系与兼容性规则见[根 README](../../../README.zh-CN.md#版本与兼容性)。

## Purpose
为调用方提供具有稳定身份、可持久接纳和可重新查询的服务入口，使业务处理独立于原网络连接，并在取消、配置热更新及进程重启时保持明确的结果和恢复边界。

## Requirements

### Requirement: 持久接纳与原 ID 去重
`Session` 创建与面向任意 `Conversation` 的输入/指令提交 SHALL 在 `SessionJournal` 持久落盘成功后才向调用方确认受理；同一 `Session` 内重复提交相同幂等标识（`requestId` / `operationId`）且参数一致时 SHALL 直接幂等返回首次接纳的持久记录而不重复入队或重复触发执行（编程接口返回结构化幂等结果，不硬编码绑定 HTTP 状态码）。

#### Scenario: 相同幂等 ID 重复提交输入不产生重复轮次
- **WHEN** 宿主以相同 `operationId` 向同一 `Conversation` 连续调用两次输入提交接口
- **THEN** 第二次调用直接返回首次接纳的记录引用，对话历史只包含一条输入记录

### Requirement: 查询与观察不改变执行

服务 SHALL 提供 session 与对话的查询、列表及活动流观察；只读查询、重连、退出观察和订阅断开均 SHALL NOT 启动、重做或取消业务处理。观察流遵循统一有界缓冲规则，在消费端断开或会话关闭时干净清理缓冲与监听器，不改变持久日志或业务终态。

#### Scenario: 原连接断开后重新观察
- **WHEN** 调用方在输入执行期间断开观察订阅，再重新建立观察
- **THEN** 服务提供当前提交边界的快照及后续状态，已完成时返回原结果，期间不中断业务执行

#### Scenario: 只读查询不触发隐式恢复或变更状态
- **WHEN** 会话处于中断待恢复或空闲态，调用方连续查询元数据、消息分页、活动快照与用量统计
- **THEN** 所有查询仅基于已持久提交事实返回确定性结果，零模型派发且零持久日志写入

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

### Requirement: 有限取消与关闭
对任意 `Conversation` 执行取消或关闭整个 `Session` SHALL 在有界排空窗口内终止未完成的采样流与需停止的在途工具，为所有已接纳但未完成的 `tool_call_id` 写入成对收口回执后原子落盘，绝不无限期阻塞调用方。

#### Scenario: 慢工具忽略取消信号时仍在有界排空窗口内落盘收口
- **WHEN** 宿主调用取消指令或关闭 `Session`，而某个在途外部工具未响应 `AbortSignal`
- **THEN** 运行时在达到有界排空超时后立即以保守中断/未知终态写入配对回执并完成持久收口

### Requirement: 停稳判定与等待入口
`Session` SHALL 提供 `whenIdle()`，`ConversationHandle` SHALL 提供按目标 `conversationId` 过滤的等价 `whenIdle()`（Python/Rust `when_idle()`）：
- 两者 MUST 共用完全一致的工作范围定义（仅按整会话 vs 单个 `conversationId` 过滤）：当已提交事实与运行态中不存在目标范围的活跃主循环采样、在途或排队工具调用、在途压缩、待排空 `followUp` 队列或 `wake: 'always'` 跨对话收件箱唤醒、内存关闭屏障 `closingConversations`，**以及归属目标范围的在途 `sideband` / `probe` 运行**时立即返回，否则零轮询等待上述活动全部收口后返回；
- 已进入 `'paused'`（如配额水位暂停）或仅存崩溃未恢复的持久 `subtree-close:*` 意图（无本进程内存关闭任务）的对话视为已停稳，不无限阻塞 `whenIdle()`；单对话 `conv.whenIdle()` SHALL NOT 被无关忙碌兄弟对话阻塞。

#### Scenario: 等待包含并发子对话的整会话完全停稳
- **WHEN** 根对话与子对话并发运行工具时宿主调用 `session.whenIdle()`；另在兄弟对话 `A` 正在运行 `probe()`（无主轮）而兄弟对话 `B` 正在执行主轮工具调用时，宿主同时调用 `A.whenIdle()`、`B.whenIdle()` 与 `session.whenIdle()`
- **THEN** `A.whenIdle()` 等待 `A` 的在途 `probe()` 完成即立刻返回而不受忙碌的 `B` 阻塞；`B.whenIdle()` 等待 `B` 主轮收口后返回；`session.whenIdle()` 在 `A` 与 `B` 全部活动（含旁路）收口转入 `'idle'` 或 `'closed'` 后返回

### Requirement: 取消的组合语义分解为三个独立参数
取消与打断控制 SHALL 通过 `Directive` 的显式布尔策略集暴露细粒度控制能力，至少独立控制排队未消费输入回收（`reclaimQueuedInputs`）、在途工具终止（`cancelRunningTools`）以及活跃后代子对话级联停止（`cascadeChildren`），连同流式草稿丢弃（`discardUncommittedDraft`）形成可预测的正交语义，不再耦合隐式通道默认副作用。

#### Scenario: 取消父对话当前轮次但保留独立持久化子对话继续运行
- **WHEN** 宿主对父对话发送 `cancel` 指令并显式设置 `cascadeChildren: false`
- **THEN** 父对话当前轮次终止收口回到 `'idle'`，而已派生的 `persistent` 子对话保持活跃继续推进

### Requirement: 事务化打断并发送
宿主向活跃 `Conversation` 原子提交“打断当前进展并注入新指示”的操作 SHALL 统一由带新消息载荷的 `interrupt` `Directive` 承载：在同一三阶段事务内完成未提交草稿清理、可选在途工具排空配对与新指示消息入队落盘，确保不会出现“旧轮次已取消但新消息丢失”的半成功窗口。

#### Scenario: 崩溃发生在打断排空期间不会丢失已接纳的新指示或留下悬空调用
- **WHEN** 宿主发起携带新消息的 `interrupt` 指令，进程在原子提交前后任一时刻遭遇强制终止并随后打开恢复
- **THEN** 会话状态要么保持打断前的完整闭合边界，要么已完整闭合旧批次并持久化新指示，不存在悬空未配对的 `tool_calls`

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

### Requirement: 可追溯执行与用量

服务 SHALL 保存解释接纳、模型调用、结果和终止原因所需记录以及已知 usage。acceptedAt、terminalAt、attempt.recordedAt 与相应事实同批保存，恢复不重置；累计 usage 更新原 attempt，重发另记 attempt，缺失字段保留未知。usage 的逐字段最终确认与数字同批保存，遵循 usage-statistics 的完整总量、缓存分项和确认合同；模型身份与执行归属从原冻结请求取得，不维护另一套持久累计账本。运行日志只记录必要脱敏故障信息，不作为恢复或计费事实。

#### Scenario: 模型断流且未报告 usage
- **WHEN** 已登记的模型调用中断且无法取得完整 usage
- **THEN** 服务记录调用及 usage 未知，不报告已知零消耗或虚构完整计量

#### Scenario: 同一次调用重复报告累计 usage
- **WHEN** 同一 attempt 多次报告累计 usage
- **THEN** 服务更新原 attempt 的已知值，不累加每次报告；进程恢复后也不重新累计原值，最终字段不因较晚缺省确认而降级

#### Scenario: 运行日志输出失败
- **WHEN** JSONL 业务提交正常，但运行 log 输出失败
- **THEN** 服务不因此重发请求或改写业务终态；JSONL 提交失败另按提交不明规则处理

#### Scenario: 只有部分字段最终确认
- **WHEN** input/output 已最终确认而缓存或 reasoning 未报告或仍临时
- **THEN** 保留完整总量及分项各自的未知/临时状态，不用业务成功替代计量确认

### Requirement: 结构化服务错误
SDK 抛出的所有服务错误 SHALL 携带稳定的机器可读 `code`、统一 HTTP `status`、清晰 `message` 与可选 JSON 对象 `details`（按需包含 `sessionId`、`conversationId`、`tool`、`callRef`、`limit`、`actual` 或 `lastCommitSeq`，绝不泄漏宿主内部对象引用）；相同失败经编程异常、活动流事件与持久历史查询呈现时 MUST 保持一致的错误码与状态码语义（其中四语言跨包统一核心映射：`499 cancelled`、`409 deadlock-detected`、`400 conflicting-behaviors`、`400 invalid-settle-preset`、`400 self-target-forbidden`、`400 invalid-output`、`400 invalid-fallback-binding`、`400 invalid-model-error-policy`、`409 invalid-reparent`、`409 reparent-cycle`、`409 max-depth-exceeded`、`403 profile-not-allowed`、`409 sideband-sealed`、`404 artifact-not-found`、`404 profile-not-found`、`404 background-task-not-found`、`409 not-paused`、`409 target-paused`、`409 effort-in-use`、`429 session-token-quota-reached`、`503 usage-overflow`、`409 session-schema-unsupported`）。

#### Scenario: 子对话越权取消兄弟对话时返回统一结构化错误码
- **WHEN** 对话 `A` 对非后代对话 `B` 调用取消并分别经工具回执与活动事件观测
- **THEN** 两处均稳定呈现 `not-descendant` 结构化约束诊断及对应 `conversationId`

### Requirement: 模型失败的公开重试分类

模型协议失败 SHALL 在三语言公开失败轮次投影面（`turns()`）统一附带读时派生的 `retryable` 布尔（Python/Rust 同时按读时投影在顶层同步暴露 `details` 并保留 `error` 对象兼容），含义为「以同一冻结请求再发一次是否可能得到不同结果」，并作为 `Profile.limits.modelRetry` 受控步内退避重试的封闭资格集合依据。它 SHALL NOT 表示终态可原地恢复或远端工具副作用可重做。`retryable` SHALL NOT 进入持久记录：它随公开投影按 `code` 由三语言一致的单一 15 码派生函数生成，因此词表调整不会让历史记录与当前分类产生两套结论。派生表 SHALL 覆盖该语言协议层会产出的全部模型码，并由枚举测试与协议层自身的 `(code, retryable)` 映射比对，禁止出现「协议可重试、公开面不写该键」的静默缺口。

持久化的 `attempt.error.details`、`turn.error.details`（针对模型错误；非模型 `ServiceError` 维持其既有结构化 `details`）以及 `WatchStream` 的 `attempt_retry.details` / `turn_failed` 详情 MUST 经按错误码索引的受控白名单过滤器 `publicDiagnostics(code, details)` 净化后随记录一并持久化并透传至实时事件与历史查询（保持实时 `WatchStream`、`turns()` 与 `SessionInspector.turns()` 100% 一致）：
- **受控上游结构 `upstream`**（可选 JSON 对象，至少含以下之一时保留）：
  - `type`：安全 ASCII token（`^[A-Za-z0-9._:/-]{1,64}$`）；
  - `code`：安全 ASCII token（`^[A-Za-z0-9._:/-]{1,64}$`）；
  - `message`：去除首尾空白后的非空字符串，按安全 UTF-8 码点边界截断至 **`<= 4096` UTF-8 字节**（`4 KiB`）。SDK SHALL NOT 对 `upstream.message` 执行自作主张的内容脱敏改写，是否脱敏或如何展示由宿主应用自行决定；`upstream.message` SHALL NOT 参与 SDK 内部的 `retryable` 或控制流推断。
- **按 `code` 索引的放行白名单**（严格剥离未知键、非法数值与跨错误码混入键）：
  - `transport`：必含封闭 7 枚举 `transport.source` 与有界 `elapsedMs`/`bytes?`/`status?`，可选 `upstream?`；
  - `incomplete-stream`：`{ elapsedMs, bytes? }`；
  - `stream-idle-timeout`：`{ limit, elapsedMs }`；
  - `rate-limit`：`{ status?: 429, retryAfterMs?, upstream? }`；
  - `model-error`：`{ status?: 200..=599, upstream? }`；
  - `invalid-request`：`{ status?: 400..=499, upstream? }`（HTTP 407 代理快速返回仍保持零详情）；
  - `model-auth`：`{ status?: 401 | 403, upstream? }`；
  - `context-overflow`：`{ status?: 400 | 413, upstream? }`；
  - `invalid-stream`：互斥双形态——2xx 非 SSE 失败 `{ status: 200..=299, code?, upstream? }`（严禁混出 `reason`），或 SSE/L2 校验失败的封闭 16 枚举 `{ reason }`（严禁混出 `status`/`upstream`）。

#### Scenario: 可重试与不可重试的边界
- **WHEN** 读取一次模型失败的公开错误
- **THEN** `transport`、`rate-limit`、`incomplete-stream`、`stream-idle-timeout` 为可重试；`context-overflow`、`context-budget`、`model-auth`、`invalid-request`、`invalid-stream`、`invalid-usage`、`unsupported-finish-reason`、`protocol-closed`、`model-error`、`model-output-too-large`、`model-stream-too-large` 为不可重试
- **AND** 期限到期、逻辑额度耗尽、恢复结果未知、工具参数或执行失败、策略或边界拒绝、存储故障与会话损坏属非模型失败，不写 `retryable`

#### Scenario: 上游 token 的语义歧义不进入可重试桶且原样保留有界上游错误信息
- **WHEN** 上游用同一 token（例如 `api_error`）既表示瞬态服务故障，又表示确定性的输出预算耗尽，并附带超过 4096 UTF-8 字节的 `error.message`；或上游 HTTP 400 返回 `{"error":{"type":"invalid_request_error","code":"invalid_schema","message":"Invalid schema for function foo"}}`
- **THEN** `api_error` 不映射为可重试的 `transport`，而是落 `model-error` 并保留 `upstream.type` 与按 UTF-8 码点边界截断至 `<= 4096` 字节且未经 SDK 改写脱敏的 `upstream.message`；HTTP 400 落 `invalid-request` 并保留 `{ status: 400, upstream: { type: "invalid_request_error", code: "invalid_schema", message: "Invalid schema for function foo" } }`，随 `attempt`/`turn` 持久化并在 `WatchStream`（`turn_failed` / `attempt_retry`）与 `turns()` 中一致可见

#### Scenario: transport 与 stream-idle-timeout 失败经白名单持久化至 attempt 与 turn 详情且不污染 stderr
- **WHEN** 模型采样遭遇中途 `stream-read-exception`（耗尽重试后整轮失败），期间原始错误详情夹杂未知键与越界数值；另测试 HTTP 502 返回 JSON `{"error":{"type":"bad_gateway","message":"upstream overloaded"}}`
- **THEN** `stream-read-exception` 的 `attempt.error.details`、`turn.error.details`、`turns()` 投影与 `turn_failed` 仅保留 `{ transport: { source: 'stream-read-exception', elapsedMs, bytes } }` 并剥离未知键；HTTP 502 在保留 `{ transport: { source: 'http-response-5xx', elapsedMs, status: 502 } }` 的同时保留有界 `upstream: { type: 'bad_gateway', message: 'upstream overloaded' }`（`turns()` 读时派生 `retryable: true` 而日志中不落盘 `retryable`），且默认向 `stderr` 写入 `0` 字节

#### Scenario: invalid-stream 失败经封闭 16 枚举白名单持久化至 attempt 与 turn 详情且严禁与 status 混出
- **WHEN** 模型采样因上游非法 `delta` 遭遇 `invalid-stream`，且调用 `publicDiagnostics('invalid-stream', ...)` 传入合法 `reason`、非法任意散文 `reason` 或同时混入 `status: 200` 与 `reason`
- **THEN** 持久记录、`turns()` 与 `turn_failed` 仅保留 `{ reason: 'invalid-delta' }`（`turns()` 读时派生 `retryable: false`）；非法散文 `reason` 被剥离为无详情；同时存在 `status: 200` 与 `reason` 时互斥保留 `{ status: 200 }`（及可选安全 `code`/`upstream`）而不混出 `reason`

### Requirement: 工具错误详情沿原调用保存

SDK 产生的工具失败详情 SHALL 随原 ToolCall 保存，公开工具事实可含可选 details。有 details 的模型工具错误回执 SHALL 使用 `{error:{code,message,details}}`，以便调用方定位拒绝；没有 details 的既有工具回执保持原合同。单次协调边界拒绝（如目标 Profile 未授权、槽位上限或技能不在允许集）SHALL 只失败本次协调操作，不中断父对话继续运行。第一停止原因与终态 SHALL 保持不可覆盖，取消与迟到失败竞争仍遵循原提交顺序。

#### Scenario: 协调边界拒绝仅失败本次派生调用而不中断父对话
- **WHEN** 父对话尝试调用 `conversation_spawn` 派生未列入 `allowedProfiles` 或携带越界 `skills` 的子对话
- **THEN** 本次调用回执保存结构化错误码与详情；父对话仍可处理该错误并选择合法配置，未创建的 child 不占活跃槽位

#### Scenario: 迟到错误不覆盖取消
- **WHEN** 取消决定已持久提交后，在途调用返回带 details 的失败
- **THEN** 原取消和停止原因保持；后来的错误不得改写已确定终态或重新启动执行

### Requirement: 数据卷单进程独占
服务 SHALL 支持通过可选的声明式 `storage` 配置控制排他锁粒度、锁文件名与会话目录组成，并在访问可写 session Journal、创建/恢复 session 或修复 Journal 尾部之前取得操作系统级非阻塞排他锁（携带不可继承 / `FD_CLOEXEC` 属性，进程退出含 `SIGKILL` 时由操作系统自动回收；同进程重入由进程内真实路径集合拒绝；单次 append 不得重新获取锁；此合同只保证同一操作系统文件锁语义，不构成分布式锁承诺）：
- **`lockScope`**（默认 `'volume'`）：
  - `'volume'` 模式在创建 `AgentServer` 时即持有覆盖整个 `dataDir` 的生命周期排他锁至服务关闭完成或进程退出；冲突时以 `volume-already-open`（409）与 `details: { constraint: "storage-owner" }` 拒绝，不得静默等待或写入卷内容；
  - `'session'` 模式不在创建 `AgentServer` 时持有整卷锁，允许同一操作系统下的多个独立进程共享同一 `dataDir` 并发操作互不重叠的 `Session`；仅在 `createSession`、`openSession`、`deleteSession` 及无 `pointId` 的 `forkSession` 时对目标 `Session` 持有覆盖该 `Session` 生命周期的排他锁，并在 `session.close()` 排空全部后台工作与关闭 Journal 后立即释放；冲突时以 `session-already-open`（409）与 `details: { constraint: "storage-owner", sessionId }` 拒绝，且对不存在的 `sessionId` MUST 先返回 `404 session-not-found` 而不得创建空目录或孤儿锁文件；
- **`lockFile`**（默认中性无品牌名 `'.lock'`）：允许宿主自定义合法单级文件名（UTF-8 长度 `1..=128`，严禁路径分隔符、`.`/`..`、控制字符、Windows 保留设备名及与保留目录/文件［`artifacts`、`index`、`journalFile` 及其 SQLite sidecar `-journal`/`-wal`/`-shm`］冲突），访问同一目录的协作进程 MUST 使用一致的 `lockScope` 与 `lockFile`；锁文件属于 SDK 内部资源，宿主进程内代码 SHALL NOT 直接打开或关闭锁文件；三语言加锁成功后在 POSIX 上 MUST 核对锁文件路径与当前持有句柄的 `(dev, ino)` 一致（失配重试，防止并发删除/重建引发过期 inode 双写），且 POSIX 下严禁在释放锁后 `unlink` 原锁路径；
- **纯自包含目录组成与启动期布局错配防护**：支持 `layout: 'per-session-dir' | 'flat'`（默认 `'per-session-dir'`，将单会话主日志、统一内容寻址 `artifacts/`、可丢弃派生 `index/` 与可选会话锁 100% 自包含内聚于 `<sessionsRoot>/<sessionId>/`，不再创建 `<dataDir>/.skill-blobs/` 或任何每会话 `skills.json`；`'flat'` 保留同级扁平布局；`deleteSession` 保留对历史遗留 `<sid>.skills.json` / `<sid>/skills.json` 的尽力清理）、`sessionsDir`（相对 `dataDir` 的安全子路径，UTF-8 长度 `0..=256`，默认 `'sessions'`，允许 `''` 直接挂于 `dataDir` 根下作为一等支持布局）与 `journalFile`（`'per-session-dir'` 主日志单级严格小写 `.jsonl` 文件名，UTF-8 长度 `7..=128`，默认 `'journal.jsonl'`）；任何非法 `storage` 配置（含路径穿越、非法字符、未知字段、Windows 设备名、保留名冲突或在 `'flat'` 模式下指定非默认 `journalFile`）MUST 在 `createAgentServer` 阶段以 `400 invalid-server-config` 拒绝；若 `createAgentServer` 启动时探测到 `sessionsRoot` 已存在另一布局的持久化会话（`'per-session-dir'` 下发现非隐藏 `*.jsonl` 文件，或 `'flat'` 下发现 `<sid>/journal.jsonl` 子目录），MUST 立即释放已获取锁并以 `409 storage-layout-mismatch`（`details: { constraint: "storage-layout", expectedLayout, detectedLayout }`）拒绝启动；
- **大小写不敏感文件系统别名防线**：在保留 `sessionId` 大小写兼容的前提下，服务 MUST 在内部通过日志底层文件身份（POSIX `(dev, ino)` / Windows 规范路径或文件索引）反查当前已打开或正在删除的会话；在大小写不敏感文件系统（如 macOS APFS / Windows NTFS）上，对已打开会话的大小写别名发起 `openSession` / `deleteSession` MUST 以 `409` 拒绝而不得双写或误删活会话；冷读取已关闭会话时若持久化 `session:meta.sessionId` 与请求 `sessionId` 不一致 MUST 返回 `404 session-not-found`。

#### Scenario: 第二服务打开同一卷
- **WHEN** 进程 A 以默认 `lockScope: 'volume'` 持有数据卷的中性锁文件 `.lock`，进程 B 尝试打开同一卷
- **THEN** B 在打开可写 Journal 或执行恢复前以 `409 volume-already-open`（`constraint: 'storage-owner'`）明确失败，不静默等待接管、不降级为可写且不修改该卷

#### Scenario: 同一卷的路径别名
- **WHEN** 两个进程通过不同路径表示同一数据卷并分别请求可写访问
- **THEN** OS 锁按规范化真实路径阻止第二个 owner

#### Scenario: 独立数据卷
- **WHEN** 两个进程分别打开互不相同的数据卷
- **THEN** 两个卷可分别取得 owner 并独立服务

#### Scenario: owner 正常关闭
- **WHEN** 卷 owner 关闭服务
- **THEN** 服务先完成既有 session/Journals 关闭，再释放卷生命周期锁，之后另一个进程可取得 owner 并恢复

#### Scenario: owner 进程异常退出
- **WHEN** 持锁进程异常终止（含 `SIGKILL`）
- **THEN** 操作系统回收进程锁，后续进程可显式打开并按原恢复合同校验数据；锁不代表未提交内容已持久化

#### Scenario: 多进程在 session 锁模式下共享 dataDir 并发操作不同会话并拦截同会话双开
- **WHEN** 进程 A 与进程 B 均以 `storage: { lockScope: 'session', layout: 'per-session-dir', sessionsDir: '', lockFile: '.app.lock' }` 打开同一 `dataDir`，进程 A 创建并运行会话 `S1`，进程 B 创建并运行会话 `S2` 后尝试 `openSession('S1')`
- **THEN** `S1` 与 `S2` 各自 100% 自包含落盘于 `<dataDir>/<sid>/{journal.jsonl, artifacts/, index/, .app.lock}`（零 `.skill-blobs/` 与 `skills.json`）并完全无锁冲突地并发推进；进程 B 对 `S1` 的 `openSession` 以 `409 session-already-open`（`details: { constraint: 'storage-owner', sessionId: 'S1' }`）被明确拒绝；待进程 A 调用 `S1.close()` 释放会话锁后，进程 B 可立即成功接管 `S1`

#### Scenario: 非法 storage 配置被同步拒绝
- **WHEN** 宿主传入含 `..` 或绝对路径的 `sessionsDir`、含路径分隔符或与 `artifacts`/`index`/`journal.jsonl` 冲突的 `lockFile`、或在 `layout: 'flat'` 下传入非默认 `journalFile`
- **THEN** `createAgentServer` 在创建目录或获取锁之前以 `400 invalid-server-config` 明确拒绝

#### Scenario: 启动期探测到与所选 layout 冲突的遗留会话文件时拒绝启动
- **WHEN** `sessionsRoot` 下已存在旧版扁平会话文件 `<sid>.jsonl`，宿主以默认 `layout: 'per-session-dir'` 调用 `createAgentServer`（或反之目录内已有 `<sid>/journal.jsonl` 却以 `layout: 'flat'` 启动）
- **THEN** `createAgentServer` 释放任何已获取的锁并以 `409 storage-layout-mismatch`（`details: { constraint: 'storage-layout', expectedLayout, detectedLayout }`）拒绝启动，不覆盖或静默孤立既有历史会话

#### Scenario: 大小写不敏感文件系统上对已打开会话的大小写别名调用被拦截
- **WHEN** 在大小写不敏感文件系统（如 macOS APFS）的 `lockScope: 'volume'` 服务中已创建并打开会话 `abc`，随后以 `ABC` 调用 `openSession('ABC')` 或 `deleteSession('ABC')`
- **THEN** 调用均被以 `409` 拒绝（若 `abc` 已关闭则冷读取核对权威 `session:meta.sessionId` 不一致返回 `404 session-not-found`），原会话 `abc` 的句柄与磁盘日志完好无损

#### Scenario: 卷级 .skill-blobs 与 sessionsDir='' 和 session 锁多进程共享无冲突
- **WHEN** 两个独立进程以 `storage: { lockScope: 'session', sessionsDir: '' }` 共享同一 `dataDir` 并发创建含技能的会话 S1、S2 并随后删除 S1
- **THEN** 数据卷中不创建 `.skill-blobs/` 或任何每会话 `skills.json`（技能由内存 `SkillLoader` / `HostSurface.skills` 提供），`listSessions` 准确返回各自会话，删除 S1 后卷内零任何 S1 残留（若存在旧版遗留 `skills.json` 亦一并清理）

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

### Requirement: 绑定切换与输入冻结
`Session` 与各 `Conversation` SHALL 支持在不重建会话的前提下显式重绑（`rebind`）、热刷新 `HostSurface`（含 `SkillLoader` 重载）或切换声明式绑定配置。核心配置（`providers`/`profiles`/`coreTools`/`skills`/`workspaceInstructions`）在**轮次接纳（Turn Start）时**通过锁定不可变 `HostSurfaceSnapshot` 内存指针贯穿全轮，防止轮次中途核心策略或 Layer 3 技能正文突变；动态 `toolGroups` 与三层会话覆盖层在每次 `BoundaryCommit` 生效；已经冻结落盘的模型请求快照 MUST 保持其出生时的模型身份、系统提示词与激活工具 Schema 不变，且各对话的工具集合始终受其 `toolPool`（默认 `'locked'`，或业务声明的 `'dynamic'`）与三层会话覆盖栈约束。

#### Scenario: 轮次边界切换 Profile 不篡改已冻结历史请求
- **WHEN** 宿主在对话运行期间通过 `SkillLoader.reload()` 或 `server.updateSurface` 更新 `skills`、核心 `completion.mode` 与动态工具组，随后对话结束本轮并开启下一轮
- **THEN** 进行中的轮次保持 Turn-Start 锁定的 `HostSurfaceSnapshot` 与已冻结历史请求不变（动态工具组在下次 `BoundaryCommit` 生效），新一轮接纳时自动采用更新后的内存快照

### Requirement: Session 活动投影与范围观察
`Session`（及各语言对齐的 `ConversationHandle`）SHALL 提供同步活动快照查询与统一的有界事件流订阅 `watch`，支持按整会话或指定 `conversationId` 范围，以及按 **19 个规范事件类型判别值**（`snapshot`、`activity`、`delta`、`turn_started`、`turn_completed`、`turn_failed`、`turn_cancelled`、`conversation_state`、`conversation_binding`、`tool`、`usage`、`attempt_retry`、`tool_progress`、`interaction`、`task_board`、`compaction_started`、`compaction_settled`、`tools_changed`、`skills_changed`）通过互斥的 `includeTypes` / `excludeTypes` 过滤观察以下 **18 类事件族**，且观察读取无需传入任何业务主体鉴权参数：
1. 订阅建立首帧：若当前事件过滤允许 `snapshot`（默认及未排除 `snapshot` 情形），立即推送当前已提交边界 `commitSeq` 的 `snapshot` 活动快照（其中每个对话活动项包含 `model: string`、非空生效推理强度时的可选 `effort?: string`、`activeHeadline: string | null` 及可选 `taskBoard` 进度计数摘要）；若 `snapshot` 被 `excludeTypes` 排除或未包含在 `includeTypes` 中，则跳过首帧快照投影与入队，但对显式传入的 `conversationId` 仍 MUST 校验存在性（不存在报 `404 conversation-not-found`）；
2. 模型流式采样期间推送瞬态增量预览 `delta`（三语言统一携带 `{ type: "delta", conversationId, turnId, requestRef, attempt, kind: "text" | "reasoning", blockIndex, text, sequence }`，每次尝试 `sequence` 从 `1` 递增；自定义协议省略 `blockIndex` 时运行时按同尝试 `(lastKind, blockIndex)` 自动补齐非负整数，忽略空文本分片）；
3. 持久边界提交时推送轮次事件（`turn_started`、`turn_completed`、`turn_failed`［三语言统一在顶层透出经白名单净化的可选 `details` 且缺省时省略非 `null`，Python/Rust 同时保留 `error.details`］、`turn_cancelled`）、对话状态与 11 相位跃迁（`conversation_state`）、**第 18 类事件对话绑定变更（`conversation_binding`）**、工具状态变更（`tool`）、步级模型用量事件（`usage`）、人工交互单变更（`interaction`）以及对话任务黑板变更（`task_board`，携带 `{ type: "task_board", conversationId, commitSeq, rev, activeHeadline, summary, items }`）：
   - **第 18 类事件 `conversation_binding`（实时绑定变更）**：凡持久提交实际改变了已存在对话（非新创建对话）的有效绑定三元组 `(effectiveModel, effectiveEffort, effectiveMaxOutputTokens)`（覆盖 `conversations.configure()` 立即生效、`BoundaryCommit` 吸收排队配置、`directive()` 改绑定、`followUp` 纯配置排空，以及由 `bindingFallback` 触发的自动回落写回［`directive`/`configure`/`BoundaryCommit`/`drainNextFollowUp`/`rewind`/`rebind`］），MUST 派生推送 1 条 `{ type: "conversation_binding", commitSeq, conversationId, model, effort?, maxOutputTokens?, changedFields, fallbackReason? }`（`changedFields` 为按 ASCII 升序排列的非空子集 `["effort" | "maxOutputTokens" | "model"]`；`effort` 与 `maxOutputTokens` 为 `null` 或未设置时省略；仅当本次变更由 `bindingFallback` 触发时附带可选 `fallbackReason: "effort-unsupported" | "model-unavailable"`，非回落变更省略该键；不复用 `conversation_state`）；
   - **`tool` 事件有界完整契约**：统一包含 `type: "tool"`、`commitSeq`、`conversationId`、`turnId`、`requestId`、`callRef`、可选 `callId`、`name`、`status`（`'running' | 'succeeded' | 'failed' | 'not-executed' | 'backgrounded'`）、`dispatchStarted`，以及按需附带的 `interactionId`、`errorCode`、`error`、`effectUncertain`、`argumentsBytes`、`argumentsOversized`、`rawArguments`（仅当原始参数内联且非内部外置/超限标记且 UTF-8 字节长度 `<= 4,096` 时附带）与 `schedule`；
   - **第 16 类事件 `usage`（步级实时 Token / Cache 用量）**：凡任意 `attempt:<requestRef>:<number>`（覆盖 `turn | sideband | probe | compaction | recall` 全用途，含不推进时间线游标的会计提交路径，且须为状态首次进入终态 `prevStatus !== newStatus`）提交至终态（三语言统一封闭三终态 `'succeeded' | 'failed' | 'cancelled'`）且五维计量字段经非负安全整数过滤后至少存在 1 项合法值（接受 `0`，排除 `null`/布尔值）时，MUST 在日志追加成功且会话未关闭后零磁盘重读地派生 `{ type: "usage", commitSeq, conversationId, turnId?, requestRef, attempt, purpose, model, status, usage, finalFields? }`；若与 `turn_completed`/`turn_failed`/`turn_cancelled` 处于同一提交批次，MUST 排在终态 `turn_*` 事件之前交付；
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

### Requirement: 观察缓冲有界且结束后可续订

观察 SHALL 使用有界缓冲，不因消费端落后而无限保留。缓冲预算 SHALL 同时约束待交付的已提交通知与本地预览唤醒，二者共用同一上限且计数口径一致（默认最多 `128` 条待交付项、序列化事件合计 `1 MiB`）。超出预算时服务 SHALL 结束该观察并返回 `slow-observer`（503），丢弃未交付缓冲，不阻塞写入方、不改变 session 执行。

在 `session-service@1.2.0` 中，观察缓冲与订阅解耦 SHALL 支持以下完全后向兼容（零值/省略行为与 `1.1.x` 一致、不影响 `SESSION_SCHEMA_VERSION = 7` 与 `implementationHash` v7）的配置与合并语义：
- **两级有界配置与校验**：
  - `AgentServerOptions.watch` 仅承载进程级传输与背压默认参数：`maxQueueItems`（默认 `128`，硬范围 `1..=16_384`）、`maxQueueBytes`（默认 `1_048_576`［1 MiB］，硬范围 `1_024..=67_108_864`［1 KiB..=64 MiB］）与 `coalesceDeltas`（默认 `false`），在 `createAgentServer` 触碰磁盘、加锁、连接 MCP 或绑定 `SkillLoader` 前同步校验，非法值或未知键报 `400 invalid-server-config`；该配置为纯运行态默认项，不随 `updateSurface` 热更。
  - 单次订阅 `WatchOptions`（`Session.watch` 与 `ConversationHandle.watch`）支持可选 `includeTypes` / `excludeTypes`、`maxQueueItems`、`maxQueueBytes` 与 `coalesceDeltas`（解析优先级：`subscription ?? serverDefault ?? sdkDefault`，显式 `false` 覆盖服务端 `true`）；非法值、未知键、同时指定 `includeTypes` 与 `excludeTypes`、空 `includeTypes`、未知事件判别值或排除全部 19 类事件的 `excludeTypes` 均报 `400 invalid-input`；`"activity"` 在四语言过滤器中统一合法（重复项自动去重）。
  - 零订阅者订阅 `delta` 时，运行时 SHOULD 经无锁类型位掩码跳过 `delta` 事件构造与锁竞争，但采样层 MUST 继续维护 `deltaTracker` 与 `hadDelta` 语义，保证流中重试与 `attempt_retry.hadDelta` 不受观察订阅影响。
- **可选无损按对话流因果屏障 `delta` 合并（`coalesceDeltas: true`）**：
  - 当队列中存在某 `conversationId` 尚未出队的合法 `delta`（无 `commitSeq`、非空 `conversationId`/`requestRef`、`attempt >= 1`、`kind ∈ {"text", "reasoning"}`、非负整数 `blockIndex`、字符串 `text`），且其后队列内未插入该 `conversationId` 的任何其他事件或会话级无 `conversationId` 事件（如 `snapshot`/会话级 `activity`），新到达且具有完全相同六元组 `(conversationId, turnId, requestRef, attempt, kind, blockIndex)` 的 `delta` SHALL 就地无损拼接 `text` 并将 `sequence` 更新为最新值；任何同对话非合并事件或会话级事件立即清除对应因果屏障，出队后绝不原地篡改已交付事件。
  - 合并判断先于条目上限校验（不增加槽位），且 MUST 在修改队列项前按新分片 UTF-8 JSON 字节增量校验 `queuedBytes + addedBytes <= maxQueueBytes`；超限则不修改原队列项、清空队列并以 `503 slow-observer` 结流。
- **首帧 `snapshot` 与统一 `lastCommitSeq` 不变量**：
  - 首帧 `snapshot` 在被过滤允许时无条件入队（即使单帧体积大于较小的 `maxQueueBytes`），后续事件入队严格校验 `count < maxQueueItems` 与 `queuedBytes + evBytes <= maxQueueBytes`。
  - 结束观察的错误 SHALL 携带 `details:{constraint:"observation", lastCommitSeq}`，标明该观察**实际交付**到的提交边界：`lastCommitSeq` 初始为 `0`，仅在消费端通过 `next()`/`Next()` 成功接收携带 `commitSeq` 的事件后单调推进；未读缓冲帧（含未读 `snapshot`）与被过滤掉的提交事件均不推进 `lastCommitSeq`；`lastCommitSeq` 是调用方有权获知的既有事实，不引入新账本。

观察不重放历史：续订按「活动观察连接断开并重连」从当前快照开始并交付之后的增量。因缓冲耗尽而结束的观察 SHALL 可按同一规则续订；调用方据 `lastCommitSeq` 与快照 `commitSeq` 判定缺口，并用既有有界读取入口（activity、消息分页、工具事实、InputView）补齐所需事实。SDK SHALL 不承诺逐条重放已丢弃的增量。

#### Scenario: 消费端落后于写入
- **WHEN** 观察者的待交付项超过有效条目上限（默认 128 条）或保留正文超过有效字节上限（默认 1 MiB）
- **THEN** 该观察以 `slow-observer` 结束，`details.lastCommitSeq` 为其已交付边界；写入方与 session 执行不受影响

#### Scenario: 缓冲耗尽后续订
- **WHEN** 调用方以同一 scope 在 `slow-observer` 之后重新观察
- **THEN** 服务先交付当前快照（若未被过滤排除），再交付该时点之后的新增量；不重放已丢弃的增量，也不重复执行任何工作

#### Scenario: 预览唤醒计入同一预算
- **WHEN** 观察者在同一观察中同时接收已提交通知与模型增量预览
- **THEN** 两类待交付项计入同一有效队列上限，不各自拥有独立预算

#### Scenario: 排除 delta 与多子代理交错开启 coalesceDeltas 及两级有界配置校验
- **WHEN** 用例 A：宿主以 `excludeTypes: ["delta"]` 订阅多子代理并发流式与流中重试场景；用例 B：宿主在 `AgentServerOptions.watch` 配置 `{ maxQueueItems: 512, maxQueueBytes: 4194304, coalesceDeltas: true }`，并通过单订阅 `WatchOptions` 覆盖 `{ maxQueueItems: 16, coalesceDeltas: true }` 观测 4 个并发子代理交错流式与 `usage`/`attempt_retry`/`turn_completed`，另一订阅传 `coalesceDeltas: false` 与较小 `maxQueueBytes`；用例 C：分别传入非法服务端 `watch` 配置与非法 `WatchOptions`（互斥、空 `includeTypes`、未知事件类型、越界上限）
- **THEN** 用例 A 收到 `snapshot` 与全部非 `delta` 生命周期/提交事件（含 `attempt_retry.hadDelta: true`）、收到 `0` 条 `delta` 且不触发 `slow-observer`；用例 B 中开启合并的订阅无损保序交付全部文本与提交事件且在超 `maxQueueBytes` 时精确返回带已交付 `lastCommitSeq` 的 `503 slow-observer`，显式 `coalesceDeltas: false` 精确覆盖服务端默认；用例 C 分别返回 `400 invalid-server-config`（零磁盘/锁副作用）与 `400 invalid-input`

### Requirement: Input 进度的稳定读取路径
SDK SHALL 提供面向任意 `Conversation` 已接纳输入与轮次的只读进度视图查询（支持单项精确读取与按接纳顺序的固定上界游标分页），返回 `sessionId`、`conversationId`、`operationId`、`commitSeq`、`branchId`、投递/纳入状态（`queued | included | reclaimed`）、当前执行相位与最终输出或结构化错误摘要，无需调用任何业务主体读取重授权，也不随切换其他分支而篡改原输入历史记录。

#### Scenario: 分页查询对话已接纳输入列表保持物理接纳序稳定
- **WHEN** 对话先后接纳多条输入并在中途执行分支切换，宿主按游标分页读取输入列表
- **THEN** 分页游标按首次持久接纳顺序稳定返回各输入视图，不受后续新提交干扰

### Requirement: Session metadata 原子创建与读取
`Session` SHALL 支持通过 `SessionJournal` 原子创建、合并更新与读取会话级透明 `metadata`（含业务方自定义标题、归属标签、模式或恢复态等纯 JSON 键值；三语言 `Session.view()`、`SessionInspector.view()` 与 `listSessionSummaries()` 均直接返回最新已提交 `metadata` 与派生 `updatedAt` 快照，SDK SHALL NOT 对 `metadata` 执行内置访问控制拦截）：
- **原子更新原语 `session.updateMetadata(patch, options?)`（Python/Rust `update_metadata`）**：
  - 仅限已打开的可写 `Session` 调用（在获取 `commitMutex` 前后均校验打开状态，已关闭报 `503 session-closed`；允许在活跃轮次运行中与 `implementationIncompatible` 漂移态调用，经标准时间线提交路径在短 `commitMutex` 下原子追加 `session:meta` 提交［推进 `branch.head`，不发安全点，不发任何 `WatchStream` 事件］，不要求会话静止）；
  - `patch` MUST 为可持久化普通 JSON 对象（非法值含 TS `undefined` 一律报 `400 invalid-input`），采用**顶层键 Merge-Patch**（非 `null` 设置/覆盖，显式 `null` 删除该顶层键，未提及键保留，嵌套对象整体替换且嵌套对象内部的 `null` 值原样保留）；合并后若为空对象则清除 `session:meta.metadata` 并返回 `undefined`/`None`，否则校验合并结果紧凑 UTF-8 JSON 字节长度 **`<= 16,384`（16 KiB）**（超限报 `400 invalid-input { field: "metadata", maxBytes: 16384 }`）；
  - **空变更零落盘短路**：若合并结果与当前 `session:meta.metadata` 规范等价（不含将历史 `{}` 归一化清除的情形）且未启用 `touchUpdatedAt`，MUST 零日志写入直接返回当前快照副本；若 `touchUpdatedAt === true`，即使 `patch` 为 `{}` 或删除不存在的键仍写入单条 `session:meta` 提交以推进 `updatedAt`；
  - **`updatedAt` 语义**：`options.touchUpdatedAt` 缺省 **`false`**（保持现有 `session:meta.updatedAt` 不变，避免后台元更新扰动对话活跃排序）；传入 `true` 时同步更新 `session:meta.updatedAt` 并由 `Session.view()` / `computeSummary()` / `manifest.summary` / 尾部增量推进即时可见；
  - **严格隔离 `Conversation.metadata`**：`Session.updateMetadata` SHALL NOT 修改任何 `conversation:<cid>.metadata`（保护对话出生隔离边界与并发工具上下文稳定）；
  - **跨 `rewind` 与 `forkSession` 一致性**：`rewind(pointId)` MUST 在 `forkNode` 原子批次内保留实时会话全局 `session:meta.{metadata, updatedAt, limitOverrides/maxSessionTokens}`（仅从目标安全点恢复 `foregroundConversationId`）；`forkSession` 省略 `options.metadata` 时继承切点处已提交的 `session:meta.metadata`（无 `pointId` 头部切点包含最新 `updateMetadata` 与 `rewind` 保留态，指定 `pointId` 切点精确截取历史），传入 `options.metadata` 时仅覆盖新会话 `session:meta.metadata` 而 SHALL NOT 覆写新会话 `conversation:<root>.metadata`。

#### Scenario: 宿主利用透明 metadata 存储业务归属并直接读取
- **WHEN** 宿主在 `createSession` 时传入 `{ tenantId: 't-1', ownerId: 'u-9' }` 并随后调用 `view()` 或 `listSessionSummaries()`
- **THEN** SDK 原样持久化并返回该 `metadata` 快照，供宿主层自行执行多租户过滤与鉴权

#### Scenario: 活跃会话原子合并更新与删键 metadata、空变更零落盘、不污染 Conversation.metadata 且经 rewind 与无锁摘要实时可见
- **WHEN** 宿主以 `{ tenantId: 't-1', title: 'Old' }` 创建会话并运行一轮，随后在会话运行或空闲时先后调用 `updateMetadata({ title: 'New', nested: { keepNull: null } })`、`updateMetadata({ title: 'New' })`（空变更）、`updateMetadata({ nested: null })`（删键），再执行 `rewind(p1)` 并通过 `Session.view()`、`listSessionSummaries()`、`inspectSession().view()` 与头部 `forkSession` 查询
- **THEN** 首次更新落盘（零 `WatchStream` 事件）、保留嵌套 `{ keepNull: null }`、`Conversation.metadata` 仍精确保持 `{ tenantId: 't-1', title: 'Old' }` 且 `updatedAt` 默认不变；第二次空变更零日志 `commitSeq` 增长；删键后 `nested` 消失且 `rewind(p1)` 与其后头部 `forkSession` 均完整保留 `{ tenantId: 't-1', title: 'New' }`；冷热态 `Session.view()`、`listSessionSummaries()` 与 `inspectSession().view()` 均 O(1) 返回最新 `metadata` 与 `updatedAt`

### Requirement: 仅删除静止 Session
`deleteSession` SHALL 仅在目标 `Session` 内 `ConversationRegistry` 中的全部 `Conversation` 均不处于 `'active'` 运行态且无未收口后台任务时允许物理清理数据卷文件与派生索引；若任一对话仍处于活跃执行态，SHALL 拒绝删除并返回结构化繁忙错误（`409 session-busy`）。对于尚未在当前服务打开的目标会话，服务 MUST 以只读方式按持久化记录判定静止边界（`pointReady`）；若持久化状态仍存在未收口活跃对话（例如崩溃残留）或未决交互，MUST 以 `409 session-busy` 拒绝删除（宿主须先显式 `open` → `recover` → `close` 后再删除）。在 `lockScope: 'session'` 模式下：
- 若目标会话正被另一进程持有，MUST 以 `409 session-already-open`（`details: { constraint: "storage-owner", sessionId }`）拒绝删除；
- 若目标会话已在当前服务打开且静止，MUST 在关闭会话与物理删除主日志及附属产物期间持续持有该会话锁，待主日志与数据清理完毕后再释放锁并清理锁文件/空目录，防止删除空窗被其他进程抢占。

#### Scenario: 子对话仍在活跃运行时拒绝删除 Session
- **WHEN** 根对话等待中而子对话 `C1` 仍处于 `'active'` 状态，宿主调用 `deleteSession`
- **THEN** 调用被拒绝并返回 `409 session-busy`，会话日志与派生索引保持完好

#### Scenario: 拒绝直接删除未打开的崩溃残留非静止会话
- **WHEN** 会话 `S_CRASH` 在轮次活跃执行期间被 `SIGKILL` 中断且当前未被打开，宿主直接调用 `deleteSession('S_CRASH')`
- **THEN** 调用被以 `409 session-busy` 拒绝且磁盘日志完好；待宿主依次执行 `openSession` → `recover` → `close` 使其回到静止边界后，`deleteSession('S_CRASH')` 成功清理

#### Scenario: session 锁模式下拒绝删除被另一进程持有的会话
- **WHEN** 进程 A 打开会话 `S1`，进程 B 在同一 `dataDir` 下调用 `deleteSession('S1')`
- **THEN** 进程 B 被以 `409 session-already-open` 拒绝，`S1` 的全部文件完好无损

### Requirement: 恢复不得重建已移除对象

recover SHALL 在任意修尾或写入前确认对象具有有效初始化且未删除。ID 枚举后对象消失或被删除 SHALL 跳过，不建目录、空 Journal 或新 session，不以 panic 中断恢复。检查 SHALL 与原生命周期边界协调；旧对象不得写入同 ID 新对象。其他真实损坏/存储错误不得当作不存在静默忽略。

#### Scenario: 枚举后并发删除
- **WHEN** recover 已取得 A/B 的快照，在恢复 A 时 B 被合法删除
- **THEN** 放行 A 后恢复跳过 B，不重建文件；关闭后再次 cold recover 仍成功

#### Scenario: 未初始化的孤立目录
- **WHEN** 扫描遇到没有有效初始化的目录
- **THEN** 不将它作为 session 修尾、创建或调度

### Requirement: 合法模型正文可持久完成

服务 SHALL 在原模型正文和协议限制内保存和完成响应。模型结果、历史与终态对同一正文的内部重复表示不得造成 `record-too-large`；不得提高 Journal 单批上限或降低既有输出上限替代消除重复。公开 text、顺序 blocks、终态 output 和后续冻结上下文 SHALL 保持同一响应内容。

#### Scenario: 默认协议接受大正文
- **WHEN** 默认协议接受低于其 wire 上限且符合 core 输出限制的 300,000 bytes 正文
- **THEN** 输入完成成功，response、assistant 消息和 output 完整一致，持久批次保持既有上限

#### Scenario: 转义正文与 reasoning
- **WHEN** 合法响应含需要 JSON 转义的正文及交错 reasoning/text blocks
- **THEN** 持久表示保留字节和顺序，不因 text 与 blocks 的重复或 JSON 封装导致合法响应提交失败

#### Scenario: 大正文完成后冷读与下一轮
- **WHEN** 大正文完成后服务冷打开，随后读取旧分支并提交下一轮输入
- **THEN** 原响应、消息和 output 不变，下一轮采用正确历史且不重复采样原请求

#### Scenario: 正文保存后提交中断
- **WHEN** 不可变正文已保存，但关联模型结果或最终消息批次只写入部分字节便中断
- **THEN** 未提交批次不发布，孤立正文不构成成功；恢复沿原已提交检查点执行，已提交模型结果不重新采样

#### Scenario: 正文文件写入失败
- **WHEN** 模型已返回合法响应，关联 Journal 尚未提交，正文文件写入失败、Journal 仍可用且没有优先的停止或到期
- **THEN** 原 attempt 记录不可重试的 storage-failed，原输入或所属 child 以 storage-failed 失败，不将本地存储错误当作网络重试重新采样；Journal 追加本身失败或不明仍沿原存储故障边界停止，不能假确认

### Requirement: 输出正文与传输流各自有界

服务 SHALL 分别约束**语义输出量**与**传输流字节**,二者独立计量,不得用其中一个替代另一个。

语义输出量 SHALL 按解码后的正文、推理与工具参数文本的 UTF-8 字节累计,尺度取自该请求所用模型声明的上下文与输出上限:语义上限为 `min(maxOutputTokens, contextTokens) × 4` bytes,下限 1 MiB、上限 8 MiB。超过语义上限时以 `model-output-too-large` 结束,不自动重试,保留已观测 usage。

传输流字节 SHALL 按传输层实际读取的字节累计(含帧、JSON 封装、usage 与工具增量),上限为 `max(4 MiB, 语义上限 × 8)`,上限 64 MiB,并可由 provider 模型声明覆盖(`streamByteLimit`,只覆盖传输上限)。超过传输上限时以 `model-stream-too-large` 结束,不自动重试,保留已观测 usage。单帧仍受独立的小上限保护,不得因放宽整条流而上不封顶。

#### Scenario: 逐帧网关的长输出
- **WHEN** 模型声明 1M 上下文与 8192 输出上限,网关逐帧推送使传输字节达到语义输出的数十倍
- **THEN** 只要语义正文与传输流分别在各自上限内,该轮正常完成;不因帧开销被判 `model-output-too-large`

#### Scenario: 传输流被灌爆
- **WHEN** 传输字节超过传输上限而语义正文仍在上限内
- **THEN** 以 `model-stream-too-large` 结束并保留已观测 usage,不谎报为语义超限

### Requirement: 恢复扫描固定原对象身份

recover SHALL 固定本次扫描的原session对象；扫描/加载与创建初始化、删除的生命周期顺序 SHALL 协调，执行等待 SHALL 位于扫描边界外。原对象被删除后，本次恢复 SHALL 跳过它，不按原ID恢复同ID新对象，不越过新对象的close。新对象仍可由宿主新的显式 `recover()` 正常恢复。

#### Scenario: 恢复执行等待期间删除并同ID重建
- **WHEN** recover已固定A/B，在A的恢复执行等待期间，旧B被删除，同ID新B接纳输入并在第一次模型请求后被close
- **THEN** 放行A只恢复原快照中的有效对象，新B不新增模型调用且Journal字节不变；新的显式 `recover()` 后新B可继续原输入

#### Scenario: 扫描等待受控I/O时关闭
- **WHEN** 扫描/冷加载受控I/O尚未结束，宿主关闭server
- **THEN** 关闭等待该I/O收尾后释放卷所有权，旧扫描不得在关闭后重新注册、修尾或派发

#### Scenario: 工具来源装配失败不回显启动参数
- **WHEN** 声明的 MCP 工具来源在**任一**公开错误路径上被标识：连接、握手或列举工具失败，装配时发现来源未连接，或把已连接来源的工具转换为工具定义时失败
- **THEN** 公开 details 只以宿主声明的 `name_prefix` 标识来源，并附一个稳定的失败分类标识；不回显启动命令、命令行参数、环境变量值或子进程输出
- **AND** 原始异常文本留在宿主可自行接入的诊断渠道，不进入公开 details：它的长度与内容不受 SDK 控制，可能包含路径、凭证或宿主本不打算公开的参数
- **AND** 该约束不改变"多个来源要能区分"这一要求——`name_prefix` 就是区分标识；若两个来源共用同一前缀，它们的工具名本已冲突，属声明错误

### Requirement: 同轮打断投递与公开说明
当 `interrupt` 或 `steer` 在轮次中途介入已生成部分工具调用的 `Conversation` 时，运行时 SHALL 为所有已被丢弃或中断的工具调用生成明确标示中断原因的配对 `role: 'tool'` 回执，并在 `BoundaryCommit` 将宿主新指示纳入历史，使模型在后续采样以及宿主在审计历史时均能清晰区分“工具真实业务报错”与“宿主主动打断转向”。

#### Scenario: 打断尚未派发的同批排队工具生成明确打断回执
- **WHEN** 模型同批发出 4 个工具调用，前 2 个正在执行、后 2 个仍在队列等待时宿主执行带 `cancelRunningTools: true` 的 `interrupt`
- **THEN** 后 2 个未执行工具写入明确标记未派发即被打断的配对回执，宿主工具调用计数精确反映后 2 个工具零外部副作用

### Requirement: 打断后显式恢复与未知结果
若在途副作用工具在被打断或进程崩溃时尚未返回确定回执，运行时在排空收口或 `session.recover()` 时 SHALL 按工具声明的重放安全性分类记录保守未知终态（如外部副作用结果未知），禁止静默伪装为“从未调用”或自动无条件重放非幂等外部写操作。

#### Scenario: 非幂等写工具在打断超时未归时标记外部结果未知
- **WHEN** 声明为不可自动重放的外部扣款工具在执行中被打断且排空窗口内未返回结果
- **THEN** 持久工具事实与配对回执显式记录外部结果未知状态，提示模型或宿主先查询核实而非盲目重发

### Requirement: 存储层原生跨会话安全点分叉（forkSession）
`AgentServer` SHALL 提供存储层原生的跨会话安全点分叉入口 `forkSession(sourceSessionId, options?)`（`options` 支持可选 `pointId`、`newSessionId` 与 `metadata`）：
- 目标 `newSessionId` 已存在时 MUST 以 `session-already-exists`（409）拒绝；源会话不存在时以 `session-not-found`（404）拒绝，且不得为不存在的源会话创建目录或锁文件；
- 若省略 `pointId`，源会话 MUST 处于静止安全边界（无活跃对话、无未决交互或排队指令，否则以 `409 session-busy` 拒绝）并截取当前活动分支最新安全边界；在 `lockScope: 'session'` 且当前服务未持有源会话时，MUST 非阻塞获取源会话排他锁（若被另一进程持有则以 `409 session-already-open` 拒绝），完成静态前缀读取后释放源锁；
- 若指定 `pointId`，MUST 校验其为源会话时间线上的合法安全点（不存在以 `404 safe-point-not-found` 拒绝）并精确截取截至该安全点的历史分支状态（即使源会话此后已在更晚节点继续推进）；在 `lockScope: 'session'` 且源会话被另一进程持有时，MUST 以严格只读零副作用方式解析源日志截至最后一个完整换行符的已提交前缀（绝不抢源写锁、绝不修尾、绝不写或删源派生索引），支持跨进程并发从活跃源会话的历史安全点分叉；
- 新建会话 MUST 在自身 `SessionJournal` 中持有重写后的独立权威 `session:meta.sessionId = newSessionId`（省略 `options.metadata` 时继承源切点 `session:meta.metadata`，传入 `options.metadata` 时仅覆盖新会话 `session:meta.metadata` 而不篡改 `conversation:<root>.metadata`），将目标会话排他锁（`session` 模式下）原子移交给返回的 `Session` 句柄，并将被引用的内容寻址不可变附件（`<sha256>.json` 与 `<sha256>.bin`，零 `skills.json` 依赖）硬链接或原子复制至新会话附件目录，使原会话与分叉会话各自独立演进且 `read_artifact` 与多模态图片完整可读。

#### Scenario: 从历史安全点分叉出独立新会话并在同一 AgentServer 内并发独立演进
- **WHEN** 会话 `S1` 以 `{ tenant: 't1', title: 'v1' }` 创建并完成第 1 轮（产出大体积附件并记录安全点 `P1`），随后调用 `updateMetadata({ title: 'v2' })` 并完成第 2 轮；宿主分别不传 `metadata` 与传入 `{ branchTag: 'alt' }` 从 `P1` 分叉出 `S2` 与 `S3`
- **THEN** `S2` 继承 `P1` 处的 `session:meta.metadata`（`{ tenant: 't1', title: 'v1' }`），`S3` 的 `view().sessionId` 为 `'S3'`、`view().metadata` 为 `{ branchTag: 'alt' }` 且两者的根对话 `Conversation.metadata` 均完好继承源对话出生隔离上下文 `{ tenant: 't1', title: 'v1' }`；`S1`/`S2`/`S3` 零 `skills.json` 依赖且可独立并发推进

#### Scenario: session 锁模式下另一进程从正在活跃运行的源会话历史安全点无锁并发分叉
- **WHEN** 进程 A 以 `lockScope: 'session'` 打开并正在执行会话 `S1` 第 2 轮（已完成含大附件的第 1 轮安全点 `P1`），进程 B 在同一 `dataDir` 下调用 `forkSession('S1', { pointId: 'P1', newSessionId: 'S2' })`
- **THEN** 进程 B 无需等待或抢占 `S1` 的会话锁，零副作用读取 `S1` 至 `P1` 的历史并成功返回独立持锁的新会话 `S2`（可正常读取第 1 轮附件并提交新轮次），且进程 A 中的 `S1` 不受任何干扰继续完成第 2 轮

### Requirement: 惰性前缀冷开与可重算衍生索引
三语言运行时 SHALL 在 `SESSION_SCHEMA_VERSION = 7` 下，允许通过会话目录下的可丢弃衍生索引（具体磁盘编码与代际轮换策略由各语言原生规格定义，侧车元数据同步索引 `role: "event"` 的 `event` 字段、`AttemptMeta` 的可空五维用量与 `finalFields`，以及按 `(delegatorCid, delegatorTurnId)` 定向查询活跃委派所需元数据）支撑与工作集大小成正比的惰性前缀冷开，并严格遵守以下可观察不变量：
- **唯一权威源与 100% 可丢弃自愈**：主日志与内容寻址附件仍是唯一持久化事实源；删除、截断或篡改衍生索引目录时，可写打开 MUST 静默丢弃失效索引并回退至流式完整重放（在后续提交或关闭时重建），只读路径 MUST 零修改回退，所有公开查询结果（含冻结分支查询与 `usage()`）逐字节等价；
- **内部存储封装边界**：三语言公开 `Session` 句柄 MUST NOT 对外直接暴露可写 `Journal` 实例或底层可变记录表（TS 私有 `journal`、Python 私有 `_journal` 且不暴露公有 `journal`/`records`、Rust 封装于 `SessionCore`），确保所有持久写入严格经由受控提交边界与关闭屏障执行；
- **有界按需读取与篡改必检**：当有效衍生索引可用时，冷开与常规查询 MUST 仅增量读取索引覆盖边界之后的尾部并按需浅读取目标消息记录，且每条按需读取的日志记录均须通过完整性校验（发现主日志盘面篡改立即返回 `503 corrupt-session`）；
- **日常高频读取与增量提交免全历史物化**：`usage()`、`pointReady()`、`activity()`、`watch()`、`recover()`（无未配对调用时）、冷 `deleteSession()`、`postToInbox()`、`messageSummaries()`、`artifactSource()`、`CompletionGate` 本轮委派查询与 `updateSurface` 活跃分支引用预检均不得强制全量物化历史消息、历史委派或工具正文；正常提交事务采用增量校验。

#### Scenario: 含数百条历史消息与 responseRef 的大会话暖冷开仅物化工作集且删除索引后结果逐字节等价
- **WHEN** 已关闭的 `v7` 会话包含 100+ 轮带外置大响应正文的历史消息且已生成衍生索引，先执行暖 `openSession` 并依次查询 `view()`、`usage()`、`activity()`、`messageSummaries()` 与 `messagesPage({ mode: 'latest', limit: 1 })`；再关闭会话、物理删除衍生索引目录后重新冷开并执行相同查询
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
  - `message_image`：`{ artifactRef, sha256, contentKind: 'binary', kind: 'message_image', conversationId, turnId?, messageIndex, role, callRef?, toolName? }`（其中 `role` 覆盖 `'user' | 'assistant' | 'tool' | 'event'`，支持持久化 `tool_scheduling_results` 等事件外置图片溯源）。

#### Scenario: 宿主对 p1 续读引用调用 artifactSource 零盘读还原来源工具与调用标识，且跨分支隔离
- **WHEN** 分支 A 中 `bash` 工具产生大输出 `p1.<sha256>`（与 `load_skill` 产生大技能溢出 `p1.<sha256>`），随后 `rewind` 形成不含该调用的分支 B，且宿主删除底层磁盘产物文件以验证零盘读
- **THEN** 在分支 A 调用 `artifactSource(p1Ref)` 零磁盘访问立即返回 `{ artifactRef: p1Ref, sha256, contentKind: 'text', kind: 'tool_continuation', callRef, toolName: 'bash', conversationId, turnId }`（即使磁盘文件已缺失也不报 `503`）；在分支 B 调用返回 `null`/`None`；对非法格式报 `400 invalid-arguments`，对未知 `branchId` 报 `404 branch-not-found`

### Requirement: 模型错误策略装配校验、运行态隔离与诊断诚实性
`AgentServerOptions.modelErrorPolicy` SHALL 作为纯运行态策略参与服务装配与错误诊断投影，并严格遵守以下可观察契约：
- **装配期零副作用校验**：`createAgentServer` MUST 在触碰磁盘、创建数据目录、获取卷/会话排他锁、连接可选 MCP 工具源或绑定 `SkillLoader` 之前同步校验 `modelErrorPolicy`；传入非法配置（非法模式、非函数、Python 异步协程函数、Go `Default` 混传 `CustomFn` 或 `Custom` 缺 `CustomFn` 等）MUST 以 **`400 invalid-server-config`**（`details: { field: "modelErrorPolicy" }`）拒绝；
- **持久化与指纹零漂移**：`modelErrorPolicy` 不写入 `SessionJournal`，不改变 `SESSION_SCHEMA_VERSION = 7` 与 `implementationHash` v7，且不随 `server.updateSurface` 热更新；服务冷重启更换 `modelErrorPolicy` SHALL NOT 触发 `409 implementation-incompatible`；
- **观察流与持久化诊断诚实性**：当自定义 `modelErrorPolicy` 对非默认重试码（如 `model-error`、`invalid-stream`、`invalid-request`）决定 `retry` 时，持久化的 `attempt:<ref>:<k>.error`、`WatchStream` 发射的 `attempt_retry` 事件以及最终失败时的 `turn_failed` / `turns()` MUST 统一保留真实原始 `ModelError.code` 与经 `publicDiagnostics(code, details)` 净化的有界详情（绝不伪造 `transport` 或丢弃 `details.upstream`）；默认 `'default'` 策略下 `attempt_retry.code` 运行期取值仍严格落于 4 个 `RETRYABLE_MODEL_CODES` 内；
- **封闭枚举与读时 `retryable` 投影不变**：`RETRYABLE_MODEL_CODES`（4 项）、`NonRetryableModelCodes`（11 项）、`TRANSPORT_SOURCES`（7 项）、`INVALID_STREAM_REASONS`（16 项）及 `turns()` 基于 15 码表的读时 `retryable` 派生保持严格不变；因自定义策略回调异常或非法返回触发的 `400 invalid-model-error-policy` 属于非模型 `ServiceError`，在 `turns()` 中 MUST 省略 `retryable` 键并保留受控结构化 `details: { reason }`。

#### Scenario: 非法 modelErrorPolicy 在装配期零磁盘零锁副作用被拒，合法切换跨重启保持指纹兼容
- **WHEN** 用例 A：宿主传入非法 `modelErrorPolicy` 调用 `createAgentServer`（附带未创建目录与 `SkillLoader`）；用例 B：会话在默认策略下完成一轮后关闭服务，重启时更换为自定义 `modelErrorPolicy` 并调用 `openSession`
- **THEN** 用例 A 立即以 `400 invalid-server-config`（`details.field === 'modelErrorPolicy'`）拒绝，未创建任何目录/锁文件且未绑定 `SkillLoader`；用例 B 中 `openSession` 返回 `compatible: true`（`implementationHash` v7 逐字节不变，零 `409`）

#### Scenario: 自定义策略重试非默认错误码与回调异常时的公开投影保持诚实与枚举零漂移
- **WHEN** 用例 A：自定义 `modelErrorPolicy` 对 `model-error`（带 `upstream.type = 'gateway_reset'`）重试至耗尽 `maxAttempts: 2`；用例 B：自定义回调抛出异常触发 `400 invalid-model-error-policy`
- **THEN** 用例 A 中 `attempt:1`/`attempt:2`、`attempt_retry`、`turn_failed` 与 `turns()` 均保留 `code: 'model-error'` 与 `details.upstream.type === 'gateway_reset'`，`turns()` 读时派生 `retryable: false`；用例 B 中 `turn_failed` 与 `turns()` 报告 `code: 'invalid-model-error-policy'`、`details: { reason: 'callback-threw' }` 且 `turns()` 省略 `retryable`（不写 `true`/`false`），同时 `attempt:1` 保留原始上游失败详情；四项封闭诊断枚举集合长度与元素保持严格不变

### Requirement: 已取消轮次部分输出的只读投影、分支一致性与观察流轻量隔离
`Session.turns()`、`ConversationHandle.turns()` 与无锁只读 `SessionInspector.turns()`（含显式 `branchId` 分支查询）SHALL 在 `status === "cancelled"` 的轮次条目上统一透传可选的 `partialOutput`（深拷贝隔离，不存在时省略），并与时间线分支、分叉、压缩和实时观察流保持以下不变量：
- **分支与分叉一致性**：`partialOutput` 随 `conv:<cid>:turn:<turnId>` 存储于 `SessionJournal`（零外部产物文件依赖）；`rewind(pointId)` 回退至取消轮次之前的安全点时，新分支 `turns()` MUST 自动不包含该取消轮次及其 `partialOutput`，而冻结旧分支经 `turns({ branchId })` 仍可只读回看；`forkSession()` MUST 无损继承活动分支（或指定安全点前缀）上已提交的 `partialOutput`；
- **分页 O(1) 原位回放契约**：宿主结合 `messagesPage`（任意 `latest`/`before`/`after`/`around` 模式）与 `turns()` 时，可通过 `partialOutput.afterMessageIndex` 直接匹配 `MessageView.index`（或 `null` 时置于对话首部）在单页内 O(1) 精准安放已取消流式草稿，无需额外联表扫描或自建客户端影子历史；
- **存储与实时流兼容零漂移**：新增可选 `partialOutput` 不改变 `SESSION_SCHEMA_VERSION = 7`、`implementationHash` v7、既有 `MessageRole`（5 项）、`RUNTIME_EVENT_KINDS`（12 项）或 `WatchEvent(turn_cancelled)` 轻量事件形态（不向 `WatchStream` 的 `turn_cancelled` 帧重复塞入大段部分正文），既有 `1.0.0`–`1.4.0` 会话数据卷无需迁移即可直接打开查询。

#### Scenario: 已取消部分输出在冷重开、无锁 inspectSession、forkSession 与 rewind 分支切换间保持确定性一致
- **WHEN** 对话在第 1 轮正常完成后，第 2 轮流式输出 `reasoning` + `text` 中途被 `cancel`；宿主依次执行：① `session.turns()` 与冷重开后 `openSession().turns()` 及无锁 `inspectSession().turns()` 校验；② `forkSession()` 后在新会话查询 `turns()`；③ 回退 `rewind()` 到第 1 轮安全点并分别查询活动分支与旧分支 `turns({ branchId })`
- **THEN** ① 冷/暖/无锁只读三处返回的 `partialOutput`（含 `text`、`blocks`、`requestRef`、`attempt`、`afterMessageIndex`、`truncated`）逐字段一致，修改返回对象不污染内存状态，且实时 `WatchEvent(turn_cancelled)` 未夹带大正文；② 分叉会话完整保留该 `partialOutput`；③ 回退后的新活动分支不包含第 2 轮及其 `partialOutput`，旧冻结分支通过 `branchId` 仍可读回完整 `partialOutput`
