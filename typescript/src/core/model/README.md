# `core/model/` — 逻辑模型请求冻结、Attempt 执行与计量观察

`core/model/` 管理单次逻辑模型请求（`requestRef`）的构建与冻结、输入级配置选择（`selection`）与技能正文注入、单次网络尝试（`attempt`）的生命周期与流式预览观察，以及上游模型失败诊断的脱敏过滤。

## 架构位置与职责边界

本模块位于 [core/execution/](../execution/README.md) 之下、[llm/](../../llm/README.md) 之上：

- **逻辑请求与网络尝试分离**：`buildRequest` 生成不可变的逻辑模型请求记录（固定完整目录身份 `providerId/modelId`、`wireModel`、私有 `modelBindingHash`、三轴归属 `origin`/`purpose`/`owner`、窗口预算快照 `contextBudget` 与冻结消息/工具 Schema）；每次实际发送由 `runAttempt` 在该 `requestRef` 下创建带递增序号的 `AttemptRecord`。
- **单向脱敏闸门（`publicDiagnostics`）**：上游流内错误帧可能回显用户提示词片段。`publicDiagnostics` 作为写入持久 `AttemptRecord` 与公开错误详情的唯一过滤门，仅放行形如 `{upstream: {type: "<合规token>"}}` 的受控标识，彻底剥离自由文本 `message`。

## 核心能力

1. **请求冻结与三轴归属（`request.ts`）**：
   - `requestAttribution` 为每个请求计算正交的三轴归属：`origin`（`generation` / `interactive-turn` / `investigation` / `loop-round` / `child-<kind>`）、`purpose`（`answer` / `summary` / `ask` / `recall`）与 `owner`（`{submissionId, turnId?, conversationKey?}`），供 `surface/usage.ts` 精确分区统计。空闲摘要单独冻结 `origin=manual-compaction`、`purpose=summary`、`owner={operationId, conversationKey:'conversation'}`，按操作冻结的技能选择构造出向副本。
   - `buildRequest` 克隆消息与工具 Schema，调用 `llm/protocol.estimateInputTokens` 计算静态输入估值并写入 `contextBudget`（含 `contextTokens`、`estimatedInputTokens`、`reservedOutputTokens`）。`buildRequest` 按所选目录项及 Provider 持久化 `modelBindingHash`。工具型 answer 可另存私有 `discoverableTools`（本轮隐藏的普通注册名）；它不是工具 schema。`providerRequest` 从发往协议的出向副本去掉该名单、技能目录（`skillDisclosure`、`catalogSkills`）、绑定指纹、交互主请求可能附带的 `submitterInputId`、私有召回字段（`recallSynthesis`、`recallFor`）以及摘要材料版本 `summaryMaterialVersion`。`parseRecallLink` 严格校验 `purpose: 'recall'` 请求上的 `recallFor` 关联与全部候选定位集合。
   - `providerRequest` 在已有 system 前缀中列出冻结的失败回执位置，批号与批内回执位次皆从 1 起算。失败事实来自逻辑消息的 `isError: true`，有完整结构化错误的回执直接传递。消息角色、顺序和回执字节保持原样。估值与发送使用同一投影，缺少该字段的旧逻辑消息继续发送原出站内容。
   - **冻结的后台任务表与出向提示**：`FrozenRequest.backgroundNotes` 是生产者在请求冻结时经 `readBackgroundNotes` 固化的私有列表，每项只有 `taskId`（交接调用的 UUID `callRef`）、冻结时刻的 `status` 与收尾归属 `retention`（`turn` / `session`），不含正文、工具名或时间。解析器以 `undefined` 表示无任务；其余输入须是最多 32 项（Session 后台硬上限）、键集精确、任务 id 为 UUID 且互不重复的数组，否则整项以 `corrupt-session` 拒绝。返回值是按任务 id 排序的独立副本，同一任务集合因此总以同一顺序冻结。`providerRequest` 经同一解析器读回并剥离该字段，在出向副本的逻辑消息后追加一条系统提示，列出任务身份、状态、归属和 `background_task` 用法。空表省略提示，P2 调度块排在该提示之后。提示只存在于出向副本，冻结的 `messages` 不增删，History 与压缩的 `sourceMessages` 物理对齐保持不变。`estimateProjectedTokens` 与 `runAttempt` 都先经过 `providerRequest`，输入估值因此按包含该提示的实际 wire 计算；附加列表的生产者须在 `buildRequest` 之后、任何预算判定和最终 `setOutboundTokenEstimate` 之前写入。压缩摘要由 `buildRequest` 新建，不继承该列表；替换请求展开来源请求，保留该列表并沿用同一条提示。
   - **P2 调度投影**在 `scheduling` 冻结 `limit`、`results`、`origins` 和可选的 `barrier`。`buildScheduleProjection` 接受已获原读取权的接纳序视图，默认生成 v4。v1–v4 每轮冻结 `snapshot` XML，读回时 v1 省略 `version`。显式选择 v5 时必须冻结 `mode`。`control` 有在途任务或屏障时沿用 `snapshot`，按队列号展示非空队、运行项、等待队首和队尾、完整计数及省略队数。`overlap` 使用不带队列布局和发送屏障的 `active` XML，最多展示首个运行项、首个排队项和末个排队项。两个档位均受 4 KiB UTF-8 上限约束，过长或无法无损写入 XML 的 provider 调用 ID 使用 `call_ref`。无在途任务和屏障时，v5 省略 `xml`，可冻结 `allSettled: true` 表示上次模型看到的在途任务已全部排空。`origins` 包含参与通知的任务（包括未展示的在途项）、屏障和选中结果的 `callRef`，供原材料读取复核。
   - 结果沿用原工具的有界回执和 `p1.`。`results` 存每项的 `callRef` 与 `content`，普通长度的原调用地址另存 `batchRef` 与 `callId`。新投影从同一已获准截点的终态为失败或未执行的原调用冻结 `isError: true`，出站结果以 `is_error: true` 表达该标记。结果通过 `result_in` 引用 `wait` 的正文时，目标条目仍带自己的失败标记。单目标 `wait` 本身可以成功，其 `items[].status` 描述目标终态。待发送屏障的正文始终优先，`paired: true` 标记已有终态原回执的屏障。其他迟到结果按终态提交序选取，平序沿原接纳序。单次 JSON 数据块最多 64 KiB，`fitScheduleProjection` 用完整出向估值取窗口可容的结果前缀，最少保留屏障或队首结果供既有压缩门裁决。其余结果留在待交付集合。
   - `providerRequest` 通过 `schedulingMessages` 在首条 system 拼接当前投影的固定调度用法。v1–v4 逐字重放各自冻结版本的提示和快照。v5 用 `schedulingGuidance` 按 `limit` 与 `mode` 渲染随包发布的基础提示，`control` 追加编排补充文本。v5 有冻结 XML 时追加该通知，有 `allSettled: true` 时追加 `<tasks view="settled" concurrency_limit="N"/>`。回执过滤后还有结果才追加 `tool_scheduling_results` user JSON。没有通知和结果的轮次仅使用固定前缀。
   - 合法原配对已经承载同一个屏障正文时只发送原回执。压缩覆盖原回执后，用冻结数据补送正文。单目标 `wait` 和目标同在当前结果块时，`deliveredRef` 与正文吻合的目标条目通过 `result_in` 指向承载正文的 wait，两个任务身份都保留。工具 schema 调度字段只加在出向副本。实际消息、工具与宿主出向投影统一计入原有请求预算。
   - `schedulingHistory` 以已采用 assistant 的 `responseRef` 锚定 `{responseRef, scheduling}`，在对应 assistant 前重放冻结的动态通知和结果。`attachSchedulingHistory` 读取同一路径的已提交请求，仅为携带通知或结果的 v5 轮次创建锚点。`lastVisibleScheduleProjection` 用同一套锚点规则反向取最近一条真正带通知的已采用投影，供 Turn 判断本轮在途通知是否与模型已见内容重复。`retainedScheduleHistory` 依当前逻辑消息顺序保留可见锚点。压缩替换复制当前 `scheduling` 并保留仍可见的历史块，摘要沿用自己的历史材料。`readScheduleProjection` 和 `readScheduleHistory` 读回冻结形式，`assertScheduleProjection` 使用原请求截点的任务贡献者、交付集合和冻结的 v5 档位及排空标记复建核对。当前读取权和采纳边界由 Session 和 Turn 持有。
2. **输入级配置换算与技能注入（`selection.ts`、`skillText.ts`）**：
   - `selection.ts` 将输入接纳时固定的 `selection` 换算为本次请求的 Provider 与模型目录项、输出限额、收窄后的用户工具列表、预设指令前缀及选中的 `skill:<id>` 来源。`frozenBinding` 按完整 key 核验冻结 wire 和绑定指纹，缺少指纹时要求匹配原执行位置的 Provider。
   - `skillText.ts` 在派发前通过 `authorizeRequestRead` 复核冻结请求的完整 `sources`（含 `skill:<id>` 与已消费内部消息来源），并在发往协议层的出向请求副本末尾附加该输入预选的 `SKILL.md` 正文（不回写污染持久化的对话历史）。目录披露、搜索回执和中转带来的 `skill:<id>` 只复核读取权，不注入正文；`catalogSkills` 即使暂时无法解析输入也不展开。`estimateOutboundTokens` 与 `estimateProjectedTokens` 对同一出向副本估算输入。新请求附齐来源后保存此估值，派发与恢复按实际投影复算，已存在的历史估值原样保留。
   - `skillCatalog.ts` 只在 interactive 主轮、workflow/loop 调查和受监督子对话的 answer 上披露目录。预选 knowledge 不进入目录。小目录一次列全并只给 `load_skill`；放不下时给固定搜索提示和 `search_skills`，命中要等下一次 answer 才能 `load_skill`。授权不可确认则整次披露不落请求。生成、direct、ask 和摘要不走这里。
3. **流式预览与累计用量观察（`observation.ts`）**：
   - `AttemptObservation` 在单次 `attempt` 运行期间实时接收协议流产出的 `delta` 与 `usage` 事件：按字段更新累计 Token 用量与已确认字段并集 `finalFields`，同时维护有序的流式预览块（`preview`）与带递增 `sequence` 的最新增量片段（`lastDelta`），通过绑定回调实时唤醒 `session.watch` 观察流。
   - 采样入口设置 `started` 并绑定本次传输的控制器。交互主轮打断只取消这个控制器，`started` 在传输返回后仍可用于提交裁决。已纳入输入的更早期限可收紧活动子采样的定时器。
4. **单次 Attempt 发送与记录构造（`attempt.ts`）**：
   - `runAttempt` 结合取消信号与剩余截止时间调用 `protocol.stream`，校验流正常结束并提取完整结果；提供 `pendingAttempt`、`succeededAttempt`、`failedAttempt`、`stoppedUnknownAttempt` 记录构造器以及供恢复重放读取已判定失败的 `judgedFailure`。本地 `started` 只表示开始尝试。传输确认是另一次通知：内置适配器在合格 SSE 响应头与响应体处调用请求回调；没有该钩子的自定义协议改在第一个 `delta`、`usage` 或 `result` 上确认。同一次 attempt 至多一次，截止或中止之后不再确认。可选 `schedulingSignal` 只接受 `ServiceError` 原因，用来结束这次活尝试；调用方自己的 signal 和 deadline 仍然优先，且不会把它当成用户取消。`isAdoptableSchedulingReply` 是主轮和子对话共用的可接纳判定：`stop` 且没有调用，或 `tools` 且每个调用都有不重复的非空 id、名称和参数字符串。截断的 `length` 不可接纳。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [request.ts](request.ts) | 定义 `FrozenRequest`、`BackgroundNote`、`RequestContextBudget` 与归属类型，冻结原消息和工具定义，解析后台任务表，生成剥离私有字段的协议出向副本 |
| [scheduleProjection.ts](scheduleProjection.ts) | 冻结有界的调度通知、迟到结果、原材料引用与屏障，读回并核对冻结数据，装配出向消息并按已采用的 assistant 锚点重放历史投影；`lastVisibleScheduleProjection` 提供"模型已见过的最新通知"，供 Turn 抑制逐字重复的同一条 `<tasks>` |
| [schedulingPrompt.ts](schedulingPrompt.ts) | 从[随包发布的调度提示](../prompts/README.md)渲染 v5 静态前缀，按能力档位选用基础提示或追加编排补充文本 |
| [selection.ts](selection.ts) | `applySelection` 换算接纳时的选择，`frozenBinding` 校验 Provider 与目录项，`selectedTools`、`skillSources` 与 `attachSources` 处理选定工具和材料来源 |
| [skillText.ts](skillText.ts) | 从会话快照投影预选技能正文，复核请求来源，估算出向输入并更新新请求的冻结估值，读取请求的输入余量。目录来源不展开正文 |
| [skillCatalog.ts](skillCatalog.ts) | 按输入上限、当前 `read` 和两道预算决定 answer 的目录模式、可加载 id，并给 W-05 替换请求重放已冻结的提示 |
| [observation.ts](observation.ts) | 实现 `AttemptObservation` 与 `ObservationPort`：管理单次 `attempt` 的流式 `delta` 预览草稿、累计 `usage` 折叠与终态封存（`seal`/`discard`） |
| [attempt.ts](attempt.ts) | 定义 `AttemptRecord`、`PendingAttempt`、`AttemptAborted`，实现 `runAttempt`、四类 `Attempt` 记录构造器、`publicDiagnostics` 脱敏闸门与 `judgedFailure` |
