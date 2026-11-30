## ADDED Requirements

### Requirement: ConversationRegistry 与正交记录键的模块落点
TypeScript 实现 SHALL 在 `src/records/conversation.ts` 与 `src/session/registry.ts` 中承载 [conversation-runtime](../../../../../../openspec/changes/2026-11-28-layer-1-conversation-core/specs/conversation-runtime/spec.md) 定义的统一会话注册中心与正交记录格式：
1. `SessionJournal` 记录键空间 SHALL 统一采用 `session:meta`、`conversation:<cid>`、`conv:<cid>:msg:<seq>` 与 `conv:<cid>:branch:<branchId>`，移除根 `'conversation'` 与 `conversation:child:*` 的分裂存储逻辑；
2. `ConversationRegistry` 在单事件循环内存中维护父子邻接表、活跃子对话瞬时计数与 `foregroundConversationId`；`setForeground(cid)` 与 `reparent(cid, newParentId)` 的全部拓扑与容量预检 MUST 在调用 `journal.append` 之前的同一同步调用栈内完成，严禁跨 `await` 间隙校验，`fsync` 成功后立即同步 `adopt` 更新内存图。

#### Scenario: reparent 在单事件循环同步帧内拦截环路且零 Journal 写入
- **WHEN** 调用 `session.conversations.reparent('A', 'B')` 且内存邻接表显示 `B` 为 `A` 的后代
- **THEN** `registry.ts` 在发起任何异步 I/O 前同步抛出结构化约束错误，`journal.append` 调用次数为 `0`

### Requirement: Profile、CompletionPolicy 与 submit_turn_output 的模块落点
TypeScript 实现 SHALL 在 `src/definitions/profile.ts` 中定义纯数据声明 `ProfileDefinition` 与 `CompletionPolicy`，并在 `src/core/tool/submitTurnOutput.ts` 中实现内置 `submit_turn_output` 门控工具（移除旧 `src/core/tool/end.ts`）：
1. `completionPolicy.validate(candidate, ctx)` 支持同步返回或 `Promise` 返回，运行时通过与工具执行超时绑定的 `AbortController` 隔离宿主回调；
2. 当 Schema 校验或 `validate` 返回拒绝时，原采样 `assistant` 消息引用保持不变，在同一 `Journal.append` 回执批次写入 `isError: true` 的标准 `role: 'tool'` 记录。

#### Scenario: 异步 validate 回调返回拒绝时写入原地错误回执
- **WHEN** `ProfileDefinition` 注入异步 `validate` 函数并返回 `{ accepted: false, feedback: '字段不完整' }`
- **THEN** `submitTurnOutput.ts` 在原调用 `callRef` 上记录失败证据并写入配对 `isError: true` 工具消息，已冻结 `assistant` 响应引用不发生回退或删除

### Requirement: 双层提示词同源装配与三维配额计数器的模块落点
TypeScript 实现 SHALL 在 `src/core/model/request.ts` 与 `src/core/execution/quotas.ts` 中分别落地双层工具提示词装配与三维解耦配额（移除旧 `src/core/execution/treeQuota.ts`）：
1. 每个内置工具的系统提示词构造器 MUST 与该工具的激活判定函数在 `src/core/model/selection.ts` 同源共址计算；业务 `ToolDefinition.usagePrompt` 仅对当前冻结 `activeBinding.tools` 中的非空项按确定性顺序拼接；
2. `src/core/execution/quotas.ts` 在每次 `Conversation` 状态切回 `'idle'` 时同步清零单轮软预算计数器，使用独立重置的 `AbortController` 驱动 `streamIdleTimeoutMs`（每个 SSE chunk 刷新定时器）与 `toolExecutionTimeoutMs`，并在累计 Token 越过 `maxSessionTokens` 时在批次闭合边界提交 `lifecycle: 'paused'`（`pauseReason: 'quota_paused'`）。

#### Scenario: SSE 流持续到达分片时刷新 streamIdleTimeoutMs 不误判超时
- **WHEN** 配置 `streamIdleTimeoutMs = 200`，模型总耗时 600ms 但每 80ms 稳定到达一个流分片
- **THEN** `quotas.ts` 在每次分片到达时重置空闲看门狗定时器，整次流式采样正常完成不触发中止

## MODIFIED Requirements

### Requirement: 已提交活动观察由Session持有
`Session` 实例（`src/session/session.ts` 与 `src/session/watch.ts`）SHALL 统一持有全会话与各 `conversationId` 的已提交状态及实时流式活动总线，覆盖所有声明式 `Profile` 对话，不再按旧固定通道切分独立观察器。

#### Scenario: 单一 Session 总线同时分发根对话与子对话活动事件
- **WHEN** 宿主通过 `session.watch({ conversationId })` 订阅指定对话事件
- **THEN** `watch.ts` 从统一会话事件源按 `conversationId` 精确过滤投递且慢消费者有界缓冲彼此隔离

### Requirement: 显式主turn终态引用由storage可逆编码
任意 `Conversation` 轮次终态对已冻结模型响应与结构化提交结果的持久引用 SHALL 由 `src/storage/newresponse.ts` 与 `src/records/conversation.ts` 统一执行两层可逆编码还原，不再区分旧 `generation` 或 `interactive` 专属终态外壳。

#### Scenario: 冷启动重放精确还原任意 Profile 轮次的最终响应引用
- **WHEN** 包含多轮对话与 `strict` 结构化输出的会话关闭后重新 `openSession`
- **THEN** 存储层可逆还原每轮最终采纳的模型响应引用与结构化输出对象

### Requirement: 工具声明在原批消费实际已采用响应
工具批次准入模块在持久化 `call:<callRef>` 记录时 SHALL 直接绑定当前 `Conversation` 轮次实际采纳并落盘的冻结 `assistant` 响应引用，统一适用于根对话与任意层级子对话。

#### Scenario: 工具调用记录精确回溯至产生该调用的冻结 assistant 响应
- **WHEN** 模型响应包含多个 `tool_calls` 并进入批次准入
- **THEN** 每条持久 `call:<callRef>` 均准确关联该已采用响应引用

### Requirement: 声明与宿主回调分离
`src/definitions/` 下的所有 `ProfileDefinition`、模型目录与工具 Schema 声明 SHALL 保持可做结构哈希计算的纯数据与显式函数槽位分离：模型凭证获取、自定义请求头、业务工具 `execute` 与 `CompletionPolicy.validate` 作为显式宿主回调注入，且不再包含任何 `Authorizer` 或 `Submitter` 鉴权回调槽位。

#### Scenario: 修改宿主工具闭包内部实现不影响未变纯声明的结构指纹校验
- **WHEN** 工具名称与参数 JSON Schema 保持不变，宿主重启进程并重新注入同签名 `execute` 函数打开会话
- **THEN** `src/server/implementation.ts` 计算的声明指纹保持兼容，无需强制 `rebind`

### Requirement: 包根导出面与服务句柄
`@solaris/agent` 包根 `src/index.ts` SHALL 导出 `createAgentServer`、统一 `Session`、`Conversation`、`ConversationRegistry`、`ProfileDefinition`、`ToolDefinition`、`ServiceError` 及相关公开类型，不再导出 `GenerationSession`、`WorkflowSession`、`InteractiveSession`、`LoopSession` 或 `Principal` 类型。

#### Scenario: 外部 TypeScript 消费者仅从包根导入即可完成多对话编排
- **WHEN** 外部包通过 `import { createAgentServer, type ProfileDefinition } from '@solaris/agent'` 编译运行
- **THEN** TypeScript 严格模式类型检查与运行期调用全部通过，无内部私有路径泄漏

### Requirement: 宿主回调的同步与 Promise 边界
业务工具 `execute`、MCP 客户端调用、Provider 凭证解析与 `CompletionPolicy.validate` SHALL 统一支持同步值或 `Promise` 返回并在异步边界捕获异常映射为结构化诊断；所有内存索引读取与 `Journal` 提交前预检 MUST 保持纯同步无 `await` 间隙。

#### Scenario: 宿主工具抛出同步异常与返回 rejected Promise 具有一致错误封装
- **WHEN** 两个业务工具分别直接 `throw new Error('boom')` 与返回 `Promise.reject(new Error('boom'))`
- **THEN** 运行时均捕获并持久化结构化工具失败记录而不导致未处理异常崩溃进程

### Requirement: 工具注册与各层工具上限
`src/core/tool/registry.ts` 与 `src/core/model/selection.ts` SHALL 统一校验全局 `registeredTools`、`Profile.tools` 以及子对话持久冻结的 `birthTools` 单调交集上限，并在装配期拒绝任何与内置保留工具名（含 `submit_turn_output`、`ask_user`、`conversation_*` 等）重名的注册项。

#### Scenario: 子对话装配期自动按父 birthTools 收紧可用业务工具集
- **WHEN** 父对话 `birthTools` 含 3 个工具，子 `Profile.tools` 声明 5 个工具
- **THEN** `selection.ts` 计算并持久冻结子对话 `birthTools` 为二者的精确交集

### Requirement: 延迟工具按冻结请求准入并按原名派发
`src/core/tool/discovery.ts` 与 `src/core/model/request.ts` SHALL 在每次 `search_tools` 准入延迟工具后，于下一冻结请求中同时装入该工具的原始参数 Schema 与非空 `usagePrompt`，并在派发期按原注册名校验该工具属于当前冻结准入集。

#### Scenario: 准入后的延迟工具按原名派发并携带其 usagePrompt
- **WHEN** 延迟工具经 `search_tools` 准入后在下一轮被模型按原名调用
- **THEN** 请求组装包含其 `usagePrompt` 且派发器直接命中原 `ToolDefinition.execute`

### Requirement: 目录身份在装配期解析,请求冻结 model 与 wire
`src/core/model/selection.ts` SHALL 在服务装配期校验全部 `Profile` 引用的 `provider/model` 目录身份，并在每次模型请求冻结时持久记录逻辑目录键与协议 wire model 名，移除请求材料上的业务 `sources` 血缘数组字段。

#### Scenario: 请求冻结后持久化逻辑模型键与实际出站 wire model
- **WHEN** 目录映射逻辑键 `corp/fast` 到 wire 名 `gpt-4.1-mini` 并发起请求
- **THEN** 冻结请求同时保留 `corp/fast` 统计归属与 `gpt-4.1-mini` 出站协议字段

### Requirement: 单事件循环拥有执行状态,提交就地串行
单个 `Session` 在 Node.js 进程内由单一事件循环实例独占持有内存运行态（`ConversationRegistry`、在途采样与调度器），所有持久状态跃迁 MUST 经 `Journal.append` 串行队列落盘并在同一回调链内原地同步 `adopt` 到内存视图。

#### Scenario: 多个子对话并发完成工具调用时按到达顺序串行写入 Journal
- **WHEN** 同一 `Session` 内 3 个活跃子对话在同一事件循环 tick 内几乎同时完成工具调用
- **THEN** 三次提交经 `Journal` 串行队列顺序 `fsync` 与同步 `adopt`，内存序号与磁盘行序严格一致

### Requirement: 普通输入的同步分支接纳
向任意未关闭 `Conversation` 提交新输入时，`src/session/branchAdmission.ts` SHALL 在同步预检帧内校验目标 `conversationId`、分支头兼容性与幂等 `operationId`，随后经单次 `Journal.append` 持久接纳，不再分支处理四套旧通道接纳逻辑。

#### Scenario: 分支头匹配时同步完成预检并单批落盘接纳输入
- **WHEN** 宿主向根对话或指定子对话提交带 `operationId` 的输入
- **THEN** 预检与持久接纳沿单一通用路径原子完成

### Requirement: 提交不可取消,关闭按序收尾
一旦某次状态变更批次已进入 `Journal.append` 底层写入队列，外部 `AbortSignal` 或 `session.close()` SHALL NOT 中断正在进行的物理写入与 `fsync`；`session.close()` MUST 等待已在队尾的提交完成并对活跃 `Conversation` 执行有界收口后再释放文件句柄与 `VolumeLock`。

#### Scenario: 调用 session.close 时等待在途 Journal 写入完整落盘后再释放锁
- **WHEN** 某轮回执批次正处于 `fsync` 阶段时宿主调用 `await session.close()`
- **THEN** 该批次完整落盘并更新内存后才关闭底层文件描述符与 SQLite 锁

### Requirement: session 绑定 channel 与 owner,重开不自动恢复
`Session` 持久元数据（`session:meta`）SHALL 绑定 `sessionId`、schema 版本、实现兼容性哈希与宿主透明 `metadata`（不再绑定固定 `channel` 枚举或强制 `owner` 主体鉴权对象）；`openSession` 仅重放/水化持久状态而不自动启动未完成的采样或工具重跑。

#### Scenario: 重开崩溃会话仅还原状态而不触发网络请求
- **WHEN** 重新调用 `openSession` 打开含未决步骤的会话目录
- **THEN** 内存精确还原崩溃前最后一次 `fsync` 批次，网络请求计数为 `0`

### Requirement: 实现指纹与显式 rebind 的模块落点
`src/server/implementation.ts` SHALL 基于会话实际使用的模型协议配置、`Profile` 完成门 Schema 及注册工具签名计算确定性哈希（不再按通道分桶），并由 `Session.rebind` 在全会话对话静止边界执行 CAS 更新。

#### Scenario: 新增未被当前会话引用的全局 Profile 不破坏既有会话指纹兼容性
- **WHEN** 宿主在服务配置中新增一个全新具名 `Profile` 并重新打开仅引用旧 `Profile` 的既有会话
- **THEN** 既有会话兼容性检查保持通过，可直接继续交互

### Requirement: 已提交工具事实按归属绑定读取
`src/session/facts.ts` 与 `src/core/surface/facts.ts` SHALL 直接从内存已提交索引按 `sessionId`、可选 `conversationId` 与分支路径同步投影工具事实，移除 `src/session/factRead.ts` 中的异步三态宿主授权门。

#### Scenario: 同步或轻量调用工具事实查询零宿主鉴权回调开销
- **WHEN** 宿主分页读取某子对话的已提交工具调用列表
- **THEN** 直接从内存索引返回确定性分页结果，不触发任何外部授权函数

### Requirement: 模型协议是可注入的异步适配边界
`src/llm/types.ts` 与 `src/llm/protocol.ts` SHALL 为所有 `Conversation` 的主采样、旁路 `sideband` 与辅助合成提供统一的可注入模型传输适配接口，支持流式文本/推理块解码与传输确认回调。

#### Scenario: 注入自定义测试模型适配器即可驱动完整多对话树测试
- **WHEN** 单测注入确定性内存流式模型适配器运行父子多对话协作
- **THEN** 主推理与子对话完全通过该统一协议端口交互，零真实外部网络依赖

### Requirement: attempt 是唯一计量事实,混键在读取边界裁决
`src/records/attempt.ts` 与 `src/core/surface/usage.ts` SHALL 以持久 `attempt` 记录作为唯一 Token 计量事实源，按 `conversationId`、模型与用途（`turn | sideband | compaction | recall`）聚合，保持旧历史混合字段名在读取投影边界向后兼容归一。

#### Scenario: 汇总含主轮与辅助用途的会话计量精确对齐各 attempt 记录之和
- **WHEN** 会话内产生多次不同用途的模型调用后读取 `session.getUsage()`
- **THEN** `totals` 与 `byConversation`、`byPurpose` 严格等于底层唯一 `attempt` 集合的精确折叠

### Requirement: usage 固定物理快照与当前交付权限
`session.getUsage` SHALL 在单次同步调用栈内固定当前最新已提交 `commitSeq` 物理快照并直接返回聚合统计，移除 `src/core/surface/usageScope.ts` 中基于业务主体读权的逐项过滤逻辑。

#### Scenario: 并发采样进行中调用 getUsage 获得自洽的单一时刻快照
- **WHEN** 后台仍有新采样流式进行时调用 `getUsage()`
- **THEN** 返回对象中的所有分组小计均精确对应同一个已提交 `commitSeq`

### Requirement: surface 只交付同步纯投影
`src/core/surface/` 下的全部视图构造函数 SHALL 保持无副作用、无 I/O、无异步宿主鉴权等待的纯函数投影，接收内存不可变快照并输出公开只读 DTO。

#### Scenario: 高频轮询会话状态摘要零磁盘写入零异步阻塞
- **WHEN** 宿主连续多次读取会话与对话状态视图
- **THEN** 每次读取均直接从内存快照同步构造返回且 `commitSeq` 不变

### Requirement: activity 同步固定所选路径与实际运行态
`src/core/surface/activity.ts` SHALL 从同一事件循环时刻的 `ConversationRegistry` 持久分支快照与内存活跃运行态（当前相位、流式缓冲与在途工具摘要）同步合成对话活动视图，不再受 `sources` 撤权遮罩或固定通道分支影响。

#### Scenario: 活跃对话活动视图同时一致反映分支 head 与当前执行相位
- **WHEN** 对话正在执行工具批次时读取其活动快照
- **THEN** 快照同步返回一致的当前 `branchId`、`head` 与活跃工具计数

### Requirement: Session 工具事实页由原路径与原 producer 当前读取限定
工具事实分页查询（`src/core/surface/facts.ts`）SHALL 按指定分支祖先路径与真实原生产 `callRef` 确定性切片排序，移除原生产者当前主体读权复核。

#### Scenario: 分支切换后指定游标稳定翻页读取历史工具事实
- **WHEN** 按固定分支游标连续翻页读取超过单页上限的工具调用记录
- **THEN** 各页无重无漏覆盖该分支路径上的全部已提交工具调用

### Requirement: Session 原请求预算只读数字快照
`src/session/context.ts` 与 `src/core/surface/context.ts` SHALL 直接返回指定 `Conversation` 最近一次冻结请求或当前窗口的只读数字预算快照（含系统层、工具层、历史投影层与剩余输出空间），移除主体授权前置拦截。

#### Scenario: 直接读取指定子对话的当前上下文窗口占用数字快照
- **WHEN** 宿主查询子对话 `C1` 的上下文预算快照
- **THEN** 立即返回各分层字节/Token 估算值与窗口比例

### Requirement: Session 单项 InputView 固定原生版本与当前材料资格
`src/session/input.ts` 与 `src/core/surface/inputs.ts` SHALL 按 `operationId` 返回固定绑定提交序号与所属 `conversationId` 的只读输入进度视图，不再执行原材料业务主体资格重检。

#### Scenario: 查询已完成的输入操作 ID 稳定返回最终轮次关联视图
- **WHEN** 输入对应的对话轮次已完成收敛后按 `operationId` 查询
- **THEN** 返回包含所属 `conversationId`、`turnId` 与完成状态的稳定视图

### Requirement: Session InputView 列表固定全物理接纳序并逐页授权
`src/session/inputList.ts` SHALL 按 `SessionJournal` 物理接纳顺序提供固定上界（1–200，默认 50）的稳定游标分页，移除逐页回调宿主鉴权函数的开销。

#### Scenario: 新输入持续到达期间旧分页游标保持原接纳顺序不漂移
- **WHEN** 获取第 1 页游标后会话又接纳了 10 条新输入，继续用原游标拉取第 2 页
- **THEN** 第 2 页紧接第 1 页末尾物理序号返回，不发生跳项或重复

### Requirement: Session 工具原值按严格 UTF-8 字节位置分片
`src/session/toolValue.ts` 与 `src/core/tool/projection.ts` SHALL 对任意 `Conversation` 的工具参数与结果产物按严格 UTF-8 码点安全边界执行字节分片读取，不再排除任何特定对话配置。

#### Scenario: 包含多字节中文字符与 Emoji 的大产物分片边界零乱码截断
- **WHEN** 分片边界恰好落在 4 字节 UTF-8 字符中间时调用字节分页读取
- **THEN** 分片器自动对齐至完整码点边界并返回精确下一次续读偏移量

### Requirement: timeline 记录形状与可重建派生索引
`src/records/timeline.ts` 与 `src/storage/journalIndex.ts` SHALL 支持会话内任意 `Conversation` 独立维护各自的分支树与安全点，并将全部 `conversation:<cid>` 及 `conv:<cid>:*` 记录纳入派生索引生成文件与 `stateDigest` 校验折叠；任何索引缺失或校验失配 MUST 自动回退至 canonical JSONL 全量重放，公开读取结果逐字节等价。

#### Scenario: 删除派生索引目录后重开多对话会话公开读取逐字节一致
- **WHEN** 手工删除 `<session>.index/` 目录后重新 `openSession`
- **THEN** 存储层自动回退全量 JSONL 重放，所有对话分支、历史与状态与删除前完全一致

### Requirement: 提示词资产随包分发,组装只投影已提交历史
`src/core/prompts/` 下的基础守卫提示词与全部 Layer 4a 内置能力提示词资产 MUST 随 npm 包 `files` 清单完整分发（由 `scripts/check-package.mjs` 强制校验）；`src/core/model/request.ts` 在组装请求消息时仅投影已持久提交的历史快照与显式同源激活的提示词层。

#### Scenario: 源码外独立目录安装打包产物后所有内置提示词正常加载
- **WHEN** 执行 `npm pack` 并在源码仓外部临时目录安装运行包含委派与严格输出模式的会话
- **THEN** 所有内置 Markdown 提示词资源零文件缺失正常装配

### Requirement: 错误映射与细节边界
`src/errors/serviceError.ts` 与 `src/errors/modelError.ts` SHALL 统一映射结构化错误码（含新增的 `not-descendant`、`deadlock-detected`、`target-closed`、`interaction-already-settled` 等），剥离内部堆栈与宿主敏感凭证后再对外暴露 `details`。

#### Scenario: 模型网关鉴权失败时错误详情不泄露原始 Authorization Bearer 密钥
- **WHEN** 上游网关返回 401 错误
- **THEN** 映射后的 `ServiceError` 准确标识凭证/上游失败分类且 `details` 中不含明文密钥

### Requirement: 持久时间戳为 ISO-8601 UTC,按解析比较
所有持久写入 `SessionJournal` 的时间戳字段（创建时间、轮次截止时间、交互过期时间 `expiresAt` 等）SHALL 统一格式化为标准 ISO-8601 UTC 字符串，并在比较先后与超时判定时按解析后的毫秒纪元值比较而非字符串字典序比较。

#### Scenario: 不同毫秒精度的 ISO-8601 UTC 时间戳按真实时刻准确比较先后
- **WHEN** 比较省略毫秒的整秒 UTC 时间戳与带三位毫秒的 UTC 时间戳
- **THEN** `src/util/time.ts` 解析为数值毫秒后给出准确顺序

### Requirement: MCP 工具源的模块落点
`src/definitions/mcpTool.ts` 与 `src/core/tool/mcp.ts` SHALL 将 MCP 工具源统一接入全局业务工具注册表供任意 `Profile` 选用（支持可选 `usagePrompt` 与延迟加载），共享同一参数持久化、产物落盘与超时取消链路。

#### Scenario: MCP 工具被根对话与子对话按各自 Profile 复用
- **WHEN** 注册 MCP 工具源并在根对话与允许的子对话 `Profile` 中启用
- **THEN** 两侧调用均复用 `mcp.ts` 统一传输与证据落盘路径

## REMOVED Requirements

### Requirement: 直接request生产者传递实际frozen响应引用
**Reason**: 旧 `workflow` 无对话直接 `request` 路径已随 `workflow` 通道退役，所有推理统一通过 `Conversation`（或 Layer 3 的 `conversation.sideband`）承载。
**Migration**: 使用 `tools: []` 的 `ephemeral` `Conversation` 或 `conversation.sideband`。

### Requirement: 显式直接缓存引用由storage核固定继承成员
**Reason**: 旧 `workflow` 直接请求缓存表已随 `WorkflowRecord` 移除。
**Migration**: 直接复用标准 `Conversation` 不可变分支消息引用。

### Requirement: 调查纠正消息在原反馈批保存已采用响应
**Reason**: 专属 `workflow` 调查纠正包装已统一合并入通用 `Conversation` 的 `CompletionPolicy`（`submit_turn_output`）纠偏批次。
**Migration**: 统一走 `src/core/tool/submitTurnOutput.ts` 与通用轮次驱动器。

### Requirement: 直接缓存checkpoint记录当前input归属
**Reason**: `records/checkpoint.ts` 检查点机制已随 `workflow` 通道移除。
**Migration**: 宿主业务阶段状态由宿主存储维护，对话进度通过持久 `Conversation` 历史追踪。

### Requirement: 并行调查由原 Context 登记且 Session 串行提交
**Reason**: `core/execution/workflow/context.ts` 嵌套调查已提升为 `ConversationRegistry` 中的一等公民子 `Conversation`。
**Migration**: 并发创建多个 `ephemeral` 子 `Conversation`，由单事件循环 `SessionJournal` 串行提交。

### Requirement: 显式 workflow continuation 的固定检查点接纳
**Reason**: `session/continuation.ts` 专属工作流续行入口已随 `workflow` 通道退役。
**Migration**: 对 `Conversation` 执行 `rewind` 后直接通过通用输入/指令入口在新分支提交输入。

### Requirement: 调查候选与 end 完成义务走同一证据路径
**Reason**: 旧 `core/tool/end.ts` 已由面向所有 `Profile` 通用的 `src/core/tool/submitTurnOutput.ts` 取代。
**Migration**: 在 `Profile` 上配置 `completionPolicy.mode: 'strict'`，由 `submitTurnOutput.ts` 复用统一工具参数与证据持久化路径。

### Requirement: 遗漏 end 的纠正沿同一批次继续
**Reason**: 专属调查遗漏 `end` 的特判逻辑已内聚为 `CompletionPolicy` `strict` 模式的通用完成门引导重采。
**Migration**: 由通用轮次驱动器在检测到未调用 `submit_turn_output` 时在单轮剩余步数预算内追加引导继续采样。

### Requirement: initial 与显式 save checkpoint 业务投影原批接线
**Reason**: `saveCheckpoint` 与 `initial` 宿主工作流回调已从 SDK 移除。
**Migration**: 宿主在调用 `Conversation` 前后自行持久化业务检查点。
