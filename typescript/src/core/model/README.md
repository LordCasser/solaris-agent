# model：模型请求生命周期

model 管理一次逻辑模型操作的归属、用途、模型、payload 与预算,记录真实调用准备的 attempt 与用量,并负责资格、许可、当次凭证、流消费、完整结果与有限重试的执行路径。

## 架构位置与职责边界

重试不换逻辑 request,也不刷新原期限;
- 协议只发送一次,不允许隐藏重发绕过 attempt 计量。
- 请求内容由 [context](../context/README.md) 冻结,wire 编码与发送由 [llm](../../llm/README.md) 完成;
- 临时流缓冲与本地预览归本次调用,不成为持久回答。
- 用量聚合读取在 [surface](../surface/README.md) 的只读入口,不能从统计入口写回用量或推断缺失值。

扩展阅读:
- [arch_example/core/model/README.md](../../../../arch_example/core/model/README.md);
- 共同合同:[model-catalog](../../../../openspec/specs/model-catalog/spec.md)、[usage-statistics](../../../../openspec/specs/usage-statistics/spec.md)。

## 当前能力

已实现最小子集:
- `buildRequest` 冻结 request 记录(目录 model 身份 `model`、wire 模型 `wireModel`、`maxOutputTokens`(缺省取目录模型上限)、执行归属 `origin`/`purpose`/`owner`、messages 独立副本、可选 `tools` 工具 schema 副本——由 [core/tool](../tool/README.md) 的有效工具集产出、随请求一并冻结,重放时不重取当前定义、`frozenAt`)并生成唯一 request 引用。
- 调用方若持有输入上的 `selection`,先用 `selection.ts` 换成该输入已选定的模型、额度、普通工具、预设前缀与 `skill:<id>`;
- `attachSources` 把该输入的 `skill:<id>` 与本对话已消费内部消息的转述来源合成冻结 `sources`(去重保序,空则省略),`buildRequest` 本身仍不读 session 配置,冻结的 `sources` 只进日志不进 wire。
- 上下文估算用这份冻结 messages,不含 skill 正文。
- 发送时 `skillText.ts` 另做协议副本,把已选快照正文附在末尾,不写回冻结记录。
- messages/tools 克隆为实际冻结 payload 后，`buildRequest` 复用 llm/protocol 的唯一 wire UTF-8 估值入口保存私有 `contextBudget:{contextTokens,estimatedInputTokens,reservedOutputTokens,headroomTokens:0}`，随原 request 批提交；
- TS 目录窗口必填，保存原绑定窗口，输出预留取实际 min(声明上限,模型上限)。
- 字段不进入 protocol payload、不包含凭证，不是累计 usage。
- 旧 request 可缺该字段，冷开不补写或从新目录重造；
- 本增量不提供公开 context reader。
- 归属由同一文件的 `requestAttribution(kind, purpose, submissionId, conversation?)` 计算并随请求冻结(E3):`origin` 是发起本次采样的执行类(`interactive-turn`/`investigation`/`generation`/`loop-round`,委派 child 对话的记录带 parent 时为 `child-<kind>`),
- `purpose` 是采样角色(`answer`/`summary`/`ask`——两轴正交,主回答与同一对话内的 ask 不可由 origin 区分),
- `owner` 是所属业务输入 `{submissionId, turnId?, conversationKey?}`:直接采样(generation 输入、workflow 直接请求)只记输入,
- 调查与 child 另记其对话与 turn。
- 各写入点按所在执行类传实参:interactive turn 与委派 child 轮/ask 带对话与 turn,workflow 调查轮带其对话,直接请求与 generation 不带;
- S4 的 `core/execution/compaction` 已为 interactive、workflow 调查及 loop 调查采样 `purpose=summary`,沿原 answer 的 origin/owner/model/output 上限与期限,不带工具;
- generation、direct request 和 child 不触发此压缩。
- 私有可选字段 `summaryFor` 指向被服务的 answer,`replaces` 把采用后的 payload 归回原请求族,`compactionAttempted` 记录本准备位置已用压缩机会;
- 它们不是包公开 API 或共同 schema。
- `historySource` 是内部可选的 `{branchId,head,untilCommit,conversationKey,conversationId,range?}`，五个基础字段必需，只有 summary 增加半开物理 `range:{from,to}`。
- execution 为主 answer 与 workflow/loop 调查 answer 首批复制真实 History 来源，summary 复制原 answer 来源并加实际选区，replacement 独立复制原 answer 完整来源；
- `buildRequest` 不臆造来源，generation、direct 与旧 request 可缺失，冷开不回填。
- 该字段不进入 wire、预算或公共包接口；
- child、ask 和 reader 接线不在本项范围。
- `historyUntilCommit` 是 ask 原历史准备的物理提交上界,由 ask 执行与 History 读取 owner 消费,不成为通用 History 重建开关。
- `runAttempt` 用冻结 payload(含冻结工具 schema)经注入协议发送恰好一次并取 result 事件(delta 事件在真实协议消费点折入绑定句柄的本地预览——`observeDelta` 记录 kind、blockIndex、chunk 文本与从 1 起的 attempt 内 sequence,缺 blockIndex 只合并连续同 kind 块、切 kind 开新块、不跨 attempt 合并,非法已知字段沿 invalid-stream 失败;
- usage 事件折叠为**累计快照**——`usage` 按字段覆盖、省略字段保留观测,该事件的 `finalFields` 并入同一 attempt 的确认集合:同一名字只计一次,缺省或不带 `finalFields` 的事件不清除既有确认),折叠结果随 result 事件返回;
- result 缺失、text 非字符串或 stop 非法 → ModelError(invalid-stream)。
- 完整响应 blocks 由 model 校验：缺省或 `undefined` 按非空 text 构造单个 text block，空 text 构造空数组；
- 显式 blocks 必须为数组，每项只含 `type`/`text`，type 为 text/reasoning、text 为字符串，普通 text blocks 按顺序拼接必须等于 result.text，显式 null 或不一致结果报不可重试的 invalid-stream。
- 原顺序、空块、相邻同类型块均保留，不从 delta 补正文；
- `runAttempt` 返回独立 blocks 副本，`succeededAttempt` 对直接 helper 调用复用同一校验并保存另一独立副本。
- 失败仍保存真实先行 usage/finalFields。
- 此处只建立原 attempt 的完整响应候选，原 request.result 与 responseRef 的采用归 Session，正文物理编码归 storage（见 [F11 响应设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md)）。

F3 起等待有界,由 `AttemptBounds`(`signal` + 可选 `deadlineAt`)表达:调用方的取消信号与输入的绝对期限都经内部 `AbortController` 协作中止在途流,并且同时结束本次等待——即使 provider 忽略信号,迟到的 result 也不能变成成功,调用方也不会被挂在没有上限的等待上。
- 被边界结束时抛 `AttemptAborted`(`reason: 'deadline' | 'cancelled'`),由执行层决定终态(deadline → failed/deadline;cancelled → 已保存停止决定收尾)。
- P1 批起 attempt 先登记后派发:`pendingAttempt` 构造派发前的 `pending` 记录(执行层在同一 journal id 下以终态记录替换,`startedAt` 贯穿保留),`succeededAttempt`/`failedAttempt` 构造终态记录,`stoppedUnknownAttempt` 把被弃流、停止结果永未确认的 attempt 收尾为 failed/`stop-unknown`。
- attempt 的 journal 键身份(`attempt:<requestRef>:<number>`,含旧无后缀键兼容与混键裁决)由 [records/attempt.ts](../../records/attempt.ts) 构造/解析(A13-TS1),本模块只负责记录值。
- A13 起成功记录携带协议报告的计量事实:`usage` 是本 attempt 的累计观测,`finalFields` 只列出**协议事件**确认最终的字段(五字段集合),二者与正文/终态在同一记录同一批提交;
- 空确认集合不写该键,缺省即"本次没有新增确认",读取侧按合同区分"未确认"与"已清除"。
- 确认只来自事件:result 的正文、stop 词表、字段齐全或 HTTP 成功都不推断最终值([usage-statistics](../../../../openspec/specs/usage-statistics/spec.md) 逐字段最终确认)。
- A15 起失败、取消、截断的 attempt 同样保留已观测计量:`consume` 的累加器归派发所有而非流所有,流被期限/取消截断或 provider 中途报错时,已折叠的观测仍留在该 attempt 上;
- `failedAttempt(code, startedAt?, cause?)` 从结束本次派发的 terminal(错误对象,(完成合同拒绝由 turn 层表达,不经此构造;结果键能力供 terminal 键定))取回观测写进记录,观测以 `WeakMap` 键在该 terminal 上、键帧刻冻结,被弃流无法再扩充已提交记录。
- 失败终态本身不产生确认,也不清除事件已做的确认(spec「输出断流但输入已确认」):失败记录写 `usage`,仅当协议事件此前确认过字段才写 `finalFields`,两者皆空则不写键。
- `stoppedUnknownAttempt` 透传入参记录已有的计量,取消收尾不抹掉已花费。
- Session 按真实 `(requestRef, number)` 持有 [observation.ts](observation.ts) 的本地句柄；
- generation、main/child、workflow direct/调查、summary 及 ask 经原结构端口显式取得本次句柄。
- `runAttempt` 在真实 send 前激活、finally 结束折叠，usage 与 result 事件均按字段覆盖、省略保留、确认集合并集累计，delta 事件折入句柄预览并经绑定回调唤醒观察所有者。
- 原终态写入和 stop-unknown 批从同一句柄取得快照合并；
- 结算由 Session 的 `settle` 决定——conversation answer 封存后保留句柄与草稿到同 ref 消息提交（`retained`），其余路径与失败终态 seal/discard 后移除，拒写保留原 pending 与仍可继续折叠的本次句柄，重试采用较晚观测；
- 已结束等待、成功封存或丢弃的句柄均不再接受迟到流，保留草稿不改变冻结计量。
- 冷开没有旧进程句柄，计量读取仍只消费 Journal，不追加逐 usage/token 批；
- WeakMap terminal 兼容路径继续保留。
- 直接 workflow 的业务拒绝保存协议 succeeded 与计量、不缓存无效正文，正常成功 attempt 与缓存仍同批。
- 事件级拒绝已在 wire 层落地(invalid-usage:无值确认、最终冲突、跨字段约束,见 llm/protocol.ts 的 foldUsage);
- 投影侧保留整次 corrupt-session 作为未经 wire 层损坏记录的兜底。
- 未实现:普通 answer 的自动重试、许可池。
- conversation 的输入预算与摘要至多两次 attempt 由 [execution/compaction](../execution/compaction.ts) 编排,复用本层原始单次调用与 attempt 构造;
- summary 两次 attempt 序数分别为 1/2,不覆盖第一条。

## 文件

- `request.ts`:
  - `FrozenRequest` 记录类型(含执行归属 `origin`/`purpose`/`owner`、可选 `sources`(选定的 `skill:<id>` 与已消费内部消息的转述来源,只进日志不进 wire)与`RequestContextBudget` 原冻结窗口／输入估值／输出预留／固定0 headroom（旧请求可缺），以及私有 `historySource` 实际 History 五字段／summary range 和 `summaryFor`/
  - `replaces`/`compactionAttempted`/`historyUntilCommit`)、
  - `RequestOrigin`/
  - `RequestPurpose`/
  - `RequestOwner`/
  - `RequestAttribution` 类型、
  - `requestAttribution`(按执行类与采样角色算归属)与 `buildRequest`(采样限额解析 + 归属冻结 + 引用生成;
  - 本函数不读 session 配置)。
- `selection.ts`:
  - 派发前把输入记录上的 `selection` 换算成本次请求的模型、输出额度、普通工具与 `skill:<id>` 来源:模型换绑走 session 的目录,工具只收窄声明的普通名(系统工具与 `end` 保留),`main`/`generate` 才用部署的私有预设正文替换系统前缀。
  - `skillSources` 只取出已选的 `skill:<id>`。
  - 不读当前显式层;
  - 没有该字段的旧输入保持调用方原绑定。
- `skillText.ts`:
  - `skillSourceNames`、`authorizeSourceRead`、`authorizeRequestRead`、`authorizeSavedSkills` 与 `skillOutbound`。
  - 它们只看调用方传入的 session 事实(channel、principal、`authorize`、快照),不导入 Session。
  - `authorizeRequestRead` 检查冻结请求的**完整** `sources`(含已选 `skill:<id>` 与已消费内部消息的转述来源,空集合不回调),由各发送点在最后一次宿主回调之后、登记 pending attempt 之前调用;
  - `skillOutbound` 只把已选快照正文附到协议消息副本末尾,不再授权。
  - 快照缺正文是 `corrupt-session`/503。
- `observation.ts`:
  - `AttemptObservation` 本地累计句柄，负责同句柄的一次性 start、只读 `isActive` 本地派发状态、active 生命周期、usage 按字段覆盖、省略保留、finalFields 集合并集、成功追加后的 seal 与隔离快照；
  - 同一句柄经 `bindPreview(requestRef, attempt, notify)` 绑定 Session 身份与本地唤醒后，
  - 还以 `observeDelta` 累计真实预览草稿（`preview` 只读 blocks、
  - `lastDelta` 携最后一次接受的 chunk——`requestRef`/
  - `attempt`/`kind`/
  - `blockIndex`/`text`/
  - `sequence`，
  - sequence 为 attempt 内从 1 起的序数），
  - `discard`/
  - `retained` 服务 Session 的结算（seal 或 discard 后的迟到流不再折入、不复活草稿）；
  - `ObservationPort` 为真实 Session dispatch 的薄结构端口（独立 helper 消费者可省略）。
- `attempt.ts`:
  - `AttemptRecord`/
  - `PendingAttempt` 类型(succeeded 记录含完整有序 blocks，succeeded 与 failed 记录都带可选 `usage` 与 `finalFields`;failed 的 `error.details` 是可选 `PublicDiagnostics`)、
  - `AttemptBounds` 边界(可选 `outbound` 只替换发给协议的请求副本)、
  - `AttemptAborted` 停止原因、
  - `runAttempt` 单次协议发送(信号/期限协作中止与有界等待,usage 事件折叠为累计快照与确认并集,失败时把该观测键在结束派发的 terminal 上)、结果校验、
  - `pendingAttempt`/
  - `succeededAttempt`/
  - `failedAttempt`/
  - `stoppedUnknownAttempt` 记录构造(失败构造从 terminal 取回已观测计量并透传取消收尾)、
  - `publicDiagnostics`、
  - `judgedFailure`(从一条已提交 attempt 记录读回判定:`failed` 且 `error.code` 为非空字符串、不是 `stop-unknown` 时返回 `{code, details?}`,`details` 仍过 `publicDiagnostics` 同一道门;
  - `pending` 是中断的发送、`succeeded` 是回答,都不算判定——恢复重放用它,不重新推导已经消失的 cause)。

### **失败诊断的单一闸门**:

- `publicDiagnostics(details)` 是唯一允许决定「一条失败可落盘什么」的入口,接受且只接受 `{upstream:{type:<token>}}`:`upstream` 是唯一键,`type` 是唯一字段,值须匹配 `^[0-9A-Za-z_.:-]{1,64}$`。
- 其它任何形状(传输层私有 `{status, code?}`、带 `message`/`truncated` 的上游散文、空块、多键 details、非法 token)一律返回 `undefined`,记录保持只有 `code` 的原形,绝不写空对象;
- 畸形诊断整块拒绝,这一层不逐字段修补。
- `failedAttempt` 用它在 `cause.details` 上过滤后写入 `error.details`,因此任何生产者都不能扩大记录内容;
- 返回的是新对象,恢复可原样重放、公开投影可独立复制。

上游自由文本不进入持久事实:`error.message` 可能回显请求正文,而 512 字节截断不是脱敏,这类 details 又走「不触发材料授权」的通道,持久化并公开就等于一条无检查的材料出口;受控 ASCII token 在结构上不可能携带材料,所以只有它获准走该通道。摘录也不参与分类——稳定码只由封闭词表与数值状态决定。

上一级:[core](../README.md) · [TypeScript README](../../../README.md)