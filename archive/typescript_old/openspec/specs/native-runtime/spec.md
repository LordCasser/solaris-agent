# native-runtime Specification

## Purpose

约束 TypeScript SDK 以 Node.js 原生机制实现共同合同。共同语义分别见 [session-service](../../../../openspec/specs/session-service/spec.md)、[generation-channel](../../../../openspec/specs/generation-channel/spec.md)、[workflow-channel](../../../../openspec/specs/workflow-channel/spec.md)、[interactive-channel](../../../../openspec/specs/interactive-channel/spec.md)、[loop-channel](../../../../openspec/specs/loop-channel/spec.md)、[tool-conversations](../../../../openspec/specs/tool-conversations/spec.md) 与 [multilanguage-sdk](../../../../openspec/specs/multilanguage-sdk/spec.md)。本规格不重复这些行为与 HTTP 字段。

## Requirements

### Requirement: Typed model-content blocks and durable responses

TypeScript SHALL preserve Chat Completions `reasoning_content` as typed `reasoning` blocks alongside plain `text` blocks, coalescing adjacent blocks of the same kind while retaining provider order. `ModelResult.text` and ordinary message content SHALL contain visible text only. The protocol adapter SHALL send saved assistant reasoning back as `reasoning_content` on continuation; summaries, signatures, and opaque provider fields SHALL remain outside displayed blocks. Per-attempt preview SHALL be in-memory and scoped by requestRef and attempt, count combined UTF-8 bytes against the existing model-content cap, and be removed after retry, failure, cancellation, or close. Accepted response blocks and tool calls SHALL be saved atomically with the original request result and assistant history. The in-memory Records model SHALL retain complete logical results, messages, raw tool arguments and parsed arguments. At the Journal physical codec boundary, canonical ordered blocks and any tool calls SHALL be stored once in an artifact referenced by the original request; this includes tool-only responses with empty blocks. Linked assistant history SHALL omit duplicate blocks and tool calls and hydrate them from its original response. ToolCall SHALL retain its originating response reference and provider call ID while physical rows omit duplicate raw arguments; cold hydration and validators SHALL match the exact original call by response, conversation, turn, provider ID, name and arguments. Large parsed arguments SHALL be saved as artifacts above the existing 8 KiB inline threshold, bounded by the frozen `maxArtifactBytes`; values beyond that bound SHALL close the call as `tool-arguments-too-large`/`not-executed` without writing an artifact or executing the tool. These references SHALL hydrate only from already committed source records during cold replay. Physical rows containing both a reference and inline body, invalid ownership/pairing, or unavailable/corrupt referenced content SHALL be rejected as corrupt storage. Artifact write failures SHALL be `storage-failed` and SHALL not be represented as invalid arguments or transport errors. Unreferenced generation/workflow business output SHALL remain independently stored.

`Session.response(requestRef)` and `GET /channels/:channel/sessions/:sessionId/responses/:requestRef` SHALL project only a complete saved result and check the original input's current read authorization. Missing or incomplete responses SHALL return `response-not-found`/404. Response reads SHALL use frozen Journal records without invoking providers, tools, callbacks, or recovery. Session activity observation SHALL expose typed deltas with original request/attempt and conversation/turn identity, including `null` conversation identity for direct requests; activity snapshots may include current in-memory partials. No durable token/event ledger is added.

#### Scenario: Stream and read a reasoning response from the package
- **WHEN** a consumer installs the SDK tarball, runs a Chat Completions generation, and reads the resulting requestRef
- **THEN** response blocks retain provider type/order, response `text` remains body-only, and the conversation need not exist

#### Scenario: Failed attempt preview and cold accepted response
- **WHEN** one attempt emits reasoning then fails, a later attempt completes, and the service is reopened
- **THEN** the failed preview is not adopted, the full accepted blocks remain readable from the original Journal, and no model call is repeated

#### Scenario: Session watcher observes concurrent content
- **WHEN** parallel conversation requests emit interleaved content deltas
- **THEN** each event carries its original requestRef, attempt, block index, conversation and turn; deltas are never combined across requests

### Requirement: Frozen request context budget projection
TypeScript SHALL expose `Session.context(requestRef)` and `GET /channels/:channel/sessions/:sessionId/context?requestRef=...` as read-only projections of one frozen request. The projection SHALL use its original input/binding, saved input estimate, selected provider/model window, frozen payload output reservation and configured headroom; it SHALL NOT use cumulative provider usage or re-estimate historical payloads. Unknown budget values SHALL be `null`, and remaining input SHALL be `max(0, window - estimate - reservation - headroom)` only when all components are known. The read SHALL authorize against the original request input and captured records without sampling, compaction, skill loading, callbacks or Journal writes. Scope failures SHALL be `invalid-context-scope`/400 and requests absent from the session SHALL be `request-not-found`/404.

#### Scenario: Read the frozen budget before a request completes
- **WHEN** a consumer queries context after the request is frozen but while its provider call is pending
- **THEN** the SDK returns that request's model and budget without changing commit sequence or waiting for its result

#### Scenario: Historical request survives rebind
- **WHEN** a session is rebound and a later input uses a different model and output reservation
- **THEN** each requestRef returns the model, binding and frozen budget belonging to that request, including the old request after cold reopen

### Requirement: 原生会话配置与冻结前缀

TypeScript SHALL 按[会话配置共同合同](../../../../openspec/specs/session-configuration/spec.md)以结构类型暴露宿主声明和 Session 操作。默认选择与输入选择 SHALL 沿原 Journal 提交，装配只验证声明和 provider，技能目录由 Node 文件 API 在新 session 初始化时读取并冻结，既有 session 恢复不依赖原目录。配置前缀 SHALL 是冻结 payload 的投影，不覆盖不可变消息；请求恢复校验沿其原 input 获取模型与预算。

#### Scenario: tarball 消费者切换默认配置
- **WHEN** 消费者在源码外安装实际 tarball 后更新默认模型并接纳新输入
- **THEN** 已接纳的排队输入保持旧模型，新输入使用新选择；重新打开保持原选择与已保存用量，无需内部模块入口

### Requirement: Journal 派生的 session activity 与 tool events

TypeScript SHALL 从当前 Journal 分支记录派生 `Session.activity()` 与 session 级 `Session.watch()` 投影，不新增持久活动账本。`Session.watch({requestId})` 保持原输入观察；省略 requestId 时先发送完整 snapshot，再对已提交活动发送完整 activity 投影，可按 conversationId 收窄，但两个 scope 不得组合。HTTP SHALL 通过 `GET /activity` 与 `GET /events` 暴露同一投影。活动输出 SHALL 不含角色标签或工具参数/结果；工具摘要按原始 arguments UTF-8 字节生成 SHA-256，并以现存记录时间或 null 表达时间。首次派发的 startedAt SHALL 与 attempt 在同一 Journal 批次保存，后续重试保留首值；旧记录缺值时不得回填。运行状态必须由当前进程、当前 epoch 的调用所有权派生；重启后无结果的已派发调用为 unknown。conversation lastEventAt 包括关联 input acceptedAt/terminalAt；loop activity 仅投影 active 或最近完成的单轮。interactive 工具事实使用 requestId+conversationId，workflow 使用 requestId+investigationRef，且值读取绑定固定 input 与 conversation，并重新执行当前 read 授权。

#### Scenario: 断开后读取当前活动
- **WHEN** 消费者断开 session 观察后查询 activity，或服务从 Journal 冷重建
- **THEN** 返回当前分支已提交的 conversation/request/tool 投影，保留原 commitSeq 和真实归属；不恢复、取消或重新执行业务工作

#### Scenario: 受控读取交互式工具事实
- **WHEN** 调用方使用同一 requestId 与 conversationId 查询工具事实和有界值，随后读取权被撤销
- **THEN** 事实使用固定 input、conversation 和提交边界，参数/证据仅沿原 callRef 受控读取；撤权后的读取被拒绝，活动摘要本身不泄露值

### Requirement: 原生受监督 conversation 调度

TypeScript SHALL 以 Node Promise、AbortController、AsyncLocalStorage 和现有 Journal 实现[共同委派合同](../../../../openspec/specs/conversation-delegation/spec.md)，不增设第二套持久任务账本。执行作用域 SHALL 使子项失败、权限和请求归属不污染兄弟或父级。等待提交通知 SHALL 先登记再复查，并在取消及关闭时释放监听；等待 SHALL NOT 占据模型或外部工具许可。

#### Scenario: 并行调查与重开
- **WHEN** 父项创建多个 child，挂起观测后关闭并显式恢复 session
- **THEN** 从同一 Journal 和未完成 ToolCall 重建 Promise 执行，复用已接纳 child 与原期限；已完成结果不重新采样

#### Scenario: 源码外 SDK 消费
- **WHEN** 消费者安装实际 tarball 并只从包根入口配置 delegation
- **THEN** workflow 与 interactive 均可创建并行 child、观测及 ask，无需导入内部调度类型或安装 MCP

#### Scenario: 委派计量沿出生归属读取
- **WHEN** 根调查委派后代并由树内发送方 ask，随后新输入或 rewind 改变活动 turn
- **THEN** 原 Journal 派生索引以出生 conversationId 及祖先身份保留范围，根 investigationRef 包含整棵子树的唯一 attempt；child 内部 key 或 conversationId 查询返回 404，interactive 仅接受输入或 session 范围

### Requirement: 原生 ESM 与结构类型装配

SDK SHALL 通过 ESM 与生成的 TypeScript 声明提供公开入口，使用普通配置、判别联合与受 JSON 约束的泛型表达 channel、输入、输出及检查点。宿主 SHALL 显式传入认证、授权、凭证、工具和流程回调；持久记录仅保存 JSON 数据与实现摘要，不序列化函数、Promise 或 SDK 活动对象。

#### Scenario: 应用定义工作流
- **WHEN** TypeScript 应用通过定义函数与回调装配 workflow
- **THEN** 本 Node 进程执行流程回调，JSON 检查点进入 session Journal；无需调用另一语言进程或运行插件容器

### Requirement: 稳定的 SDK 服务句柄

TypeScript 根入口 SHALL 通过 `createAgentServer` 返回冻结的 `AgentServer` 句柄，其公开操作仅包括 `createSession`、`openSession`、`listSessions`、`deleteSession`、`recover` 与 `close`。运行时 Map、许可池、配置、协议及关闭状态 SHALL 保持在 SDK 实现边界内；`AgentRuntime` 可以供仓库源码级白盒测试使用，但 SHALL NOT 由 package 根入口或 package exports 暴露。`Session` 与 `Submission` SHALL 由公开工厂产生并通过类型声明描述。

runtime SHALL 在装配时保存 `ServerOptions` 的浅拷贝并冻结该副本，后续修改调用者的 options 顶层字段不得改变已创建服务。channel 与 provider 数据继续由既有定义及校验路径复制冻结；回调函数仍由部署进程持有。

#### Scenario: 独立安装根包
- **WHEN** 消费者只安装打包后的通用 SDK 并调用 `createAgentServer`
- **THEN** 得到的句柄只包含六个服务操作，不暴露 sessions、options、permits 或 AgentRuntime 构造入口；严格 TypeScript 消费者不能访问这些内部成员

#### Scenario: 工厂之后替换装配 options
- **WHEN** 调用方在创建服务后替换原 options 的实现摘要、授权回调、协议或 provider 列表
- **THEN** 已创建服务继续使用装配时保存的顶层配置，且既有 session 仍按原实现依赖和授权检查处理

#### Scenario: 定义 0.1.0 初始服务句柄
- **WHEN** TypeScript SDK 确定首次正式打包版本的公共边界
- **THEN** 根入口只提供 `createAgentServer` 工厂及六个公开服务操作，不将实现类和值对象作为稳定入口；该边界不声明已有发布或兼容迁移

### Requirement: Session metadata 与静止删除

TypeScript SHALL 将可选 JSON object metadata 与首次 init 同批保存；幂等 create 保留首次值，view/list 仅在授权后返回副本，省略 metadata 时投影继续省略。`AgentServer.deleteSession` SHALL 只要求 init 归属及当前 `action: 'delete'` 授权，不依赖旧实现或历史材料读取。它 SHALL 仅在 Journal 串行边界确认无活动调用、未终结输入、子工作或活动 loop 调度后原子移出 `sessions` 可见目录并清理；忙碌拒绝不得停止工作。删除期间旧 handle 永久失效，同 ID 的后续 create SHALL 创建新对象；旧授权或提交不能作用于新对象。Server close SHALL 等待已开始的删除清理后释放卷锁。

#### Scenario: 元数据幂等及授权读取
- **WHEN** 首次 create 保存 metadata，随后以不同 metadata 重试，并用获准 view/list 读取
- **THEN** 返回首次值的独立 JSON 副本；未授权读取不返回 metadata，省略值的 session 不合成空对象

#### Scenario: 删除和旧对象并发
- **WHEN** 空闲 session 删除完成后，同 ID 显式创建新 session，旧删除授权或输入授权才返回
- **THEN** 旧操作不能删除或写入新 session

#### Scenario: 活动 session 删除
- **WHEN** session 有在途调用、排队输入、未终结持久输入、子工作或等待中的 loop 调度
- **THEN** delete 返回 `session-busy`/409，不取消、不丢弃工作；未启动或已收尾停止的 loop 可以删除

### Requirement: Tool registration 与 conversation configuration

TypeScript SHALL 用 `ServerOptions.registeredTools` 装配用户工具，用 channel `tools` 表达名称上限；conversation 创建时省略工具选择继承上限，显式选择与上限求交。workflow/loop SHALL 使用 `execute.configurations` 具名配置，调用通过 `configurationKey` 选取；interactive 主对话使用 `conversation`。用户工具执行每次检查当前工具授权和材料来源。child 工具由目标/channel/输入及当前授权决定，不继承父级工具范围。`end` 与协调工具由 SDK 按场景管理，不占用用户注册名。

#### Scenario: 显式选择超出 channel 工具上限
- **WHEN** conversation 选择包含未被 channel 暴露的注册工具
- **THEN** 模型请求只包含两者交集，且未选工具不会因已全局注册而执行

#### Scenario: workflow 选择具名 conversation 配置
- **WHEN** workflow 使用 `ctx.request` 或 `ctx.investigate` 并传入 configurationKey
- **THEN** 请求使用该配置的模型、预算和工具选择；direct request 不继承调查工具

#### Scenario: child 使用目标自己的工具范围
- **WHEN** child target 有不同工具选择并读取父级传来的材料
- **THEN** child 按目标配置与当前授权执行，读材料另按来源 read 权限检查，不要求有执行来源工具的权限

### Requirement: Promise 调度与合作取消

运行时 SHALL 用 Promise 管理异步调用，使用 AbortSignal 传递本地取消与期限。session 写入 SHALL 由串行 Promise 队列协调；模型和工具的进程内许可 SHALL 与持久 attempt、执行标记及期限分别管理。异步完成后 SHALL 核对有效 invocation，不能以 Promise 已完成代替持久采用。

#### Scenario: 关闭前的异步回调迟到
- **WHEN** 旧回调在 session 关闭或后续恢复后才返回
- **THEN** 旧 invocation 不能提交状态或重新挂上定时器；恢复使用持久记录重新建立本地任务和信号

### Requirement: Node 文件提交与历史引用

Journal SHALL 使用 Node 文件 API 串行追加 JSONL 批次，完整写入后才发布 Map 视图和提交序号。只读重放 SHALL 不修复尾部；显式可写恢复才可截除末尾不完整批次。冻结 payload SHALL 引用不可变消息前缀，压缩仅为替代请求建立投影，不改写原消息或旧请求。

#### Scenario: FileHandle 部分写入后失败
- **WHEN** 一行批次只写入部分字节便发生写入错误
- **THEN** Journal 进入故障状态，不发布候选内存视图；重新打开按磁盘完整行确定事实，恢复不能沿旧 Map 继续派发

### Requirement: 异步协议与工具边界

模型协议 SHALL 通过 `AsyncIterable<ModelEvent>` 向 core 提供单次发送的事件流，持久重试由 core 管理。工具 SHALL 通过普通定义及 execute/bind 回调进入共同执行路径；MCP 活动连接及临时凭证 SHALL 仅属于本次绑定，不进入 session JSON。

#### Scenario: 已保存工具证据后重新打开
- **WHEN** 证据已有持久记录而工具回执尚待格式化
- **THEN** 运行时使用已有 JSON 或附件证据继续，不因旧 Promise 或 MCP 连接已经消失而重新执行工具

### Requirement: Node HTTP 与可替换宿主

HTTP 适配 SHALL 使用公开 Session 接口与 Node HTTP Server，SSE SHALL 消费同一异步观察事件。宿主认证回调 SHALL 独立于业务输入；观察连接和 Promise 缓冲不拥有持久业务执行。实现细节和验证入口 SHALL 在语言 docs 中维护。

#### Scenario: HTTP 观察断开
- **WHEN** Node response 关闭并中止观察 AbortSignal
- **THEN** 适配层清理观察和心跳，本次业务执行继续遵循根 session-service 合同

### Requirement: 可选 MCP 子路径

TypeScript SDK SHALL 将 MCP 作者接口限定在 `solaris-agent/mcp` 子路径，并以 optional peer 声明官方 MCP client。根入口的执行依赖与公开类型声明 SHALL 不要求安装或加载 MCP client；源码开发与 MCP 验证可以使用开发依赖。

#### Scenario: 应用只安装通用 SDK
- **WHEN** 消费者在干净目录安装打包 SDK 并省略开发依赖，且没有显式安装 MCP client
- **THEN** 根 SDK、HTTP 与模型协议可导入，根公开类型可由消费者编译；未请求的 MCP 包不会被自动安装或加载

#### Scenario: 应用显式采用 MCP
- **WHEN** 消费者安装受支持的 MCP client 并导入 MCP 子路径
- **THEN** 可以构造原生 ToolDefinition 并沿现有 core 执行；schema、授权、取消与未知动作恢复仍遵守共同合同

#### Scenario: 应用未安装 MCP 却导入集成
- **WHEN** 未安装 MCP client 的消费者显式导入 MCP 子路径
- **THEN** 标准模块解析明确失败，不静默启用替代实现或运行时安装依赖

### Requirement: 模型客户端替换的单次发送保真

TypeScript 模型协议替换 SHALL 先以现有协议 fixture 核验发送次数、工具增量、usage、完整终态、错误映射及取消，再决定采用或保留当前实现。若采用官方 SDK，SHALL 关闭隐藏重试；core 的持久 attempt、冻结请求与原期限保持唯一执行依据，不增加协议内恢复层。

#### Scenario: 候选 SDK 默认自动重试
- **WHEN** 评估的官方 SDK 对传输或限流错误缺省进行重试
- **THEN** 替换方案显式关闭该重试，并以一次 protocol 调用只有一次 HTTP 请求的受控验证作为采用前提

#### Scenario: SDK 无法保持现有受控协议语义
- **WHEN** 候选 SDK 的工具流、结束判断或错误映射未能通过既有协议失败场景
- **THEN** 继续使用当前实现并记录差异，不通过新增兼容开关或隐藏重发掩盖偏差

#### Scenario: 解析事件丢弃结束证据
- **WHEN** SDK typed stream 对正常结束、缺少 DONE 或 DONE 后额外数据返回完全相同的 chunk 序列
- **THEN** 不以 chunk 归约推断原始流完整；评估公开 raw Response 能否保留证据及减少自有实现，不能因采用 SDK 而放宽当前终态校验

### Requirement: 持久记录解释与活动执行分离

TypeScript 运行时 SHALL 在内部记录模块集中定义持久记录类型、只读投影与同一套完整性规则。重放批次 SHALL 执行完整 validator；热候选 SHALL 从已验证前缀按写集及其反向依赖执行等价规则，保留完整 validator 作为独立物化差分与冷重建 oracle。记录解释 SHALL 只依赖记录及锁定配置，不依赖 core 活动状态。Journal 继续拥有串行提交和发布边界；StoredSession 继续拥有 epoch、invocation、恢复 Promise、观察与计时器，不复制执行事实或另建调度器。

#### Scenario: 重放与运行时提交检查同一记录
- **WHEN** 冻结请求、不可变消息或工具调用配对不满足完整性规则
- **THEN** 重放和候选提交依照同一完整性规则拒绝该状态，不通过活动执行恢复、修补或忽略完整批次

#### Scenario: 关闭后的旧执行回调返回
- **WHEN** core 关闭或显式恢复后，原异步回调迟到
- **THEN** 原 StoredSession 沿既有 epoch、invocation 与 Journal 提交边界检查采用资格，记录模块不保存第二份资格或重新派发任务

### Requirement: 调查结束候选使用原生判别联合与同一证据路径

TypeScript SHALL 通过可选 `ConversationConfig.end` 表达冻结的 object JSON Schema，并在 `investigate` 开始前要求该定义。直接请求与调查的结果 SHALL 分别使用 `WorkflowRequest` 与 `WorkflowInvestigation`；后者的 completed 分支提供 `callRef` 和 `ToolFactValue`，内部调查终态使用 callRef 分支，不用空 text 兼容旧结果。共同完成义务、独占批次、停止与恢复规则见根 [workflow-channel](../../../../openspec/specs/workflow-channel/spec.md)。

#### Scenario: 同一进程恢复已经保存的 end 证据
- **WHEN** 调查的工具证据已写入，而配对、batch 收尾或调查终态未完成
- **THEN** Promise 调度继续原 call 的剩余提交，候选仍引用原 evidence，公共结果不要求序列化旧闭包或重建 MCP 连接

### Requirement: 只读事实绑定不可变记录视图

TypeScript SHALL 在异步授权前绑定原 Journal 的不可变记录视图与提交序号，以公开 Session/WorkflowContext 方法投影已闭合 ToolCall，并通过字段引用读取原验证参数及 evidence/artifact。不得为读取复制全历史 Map 或增加持久事实账本。结构化收尾及读取共同语义见根 [tool-conversations](../../../../openspec/specs/tool-conversations/spec.md) 和 [workflow-channel](../../../../openspec/specs/workflow-channel/spec.md)。

#### Scenario: 授权等待期间产生新提交
- **WHEN** 事实页等待宿主 read 授权，调查同时保存新工具回执
- **THEN** 该页仍采用进入读取时的记录视图与边界，后续按同一边界读取不会增加新回执；新的边界才能观察新事实

### Requirement: 缺少 end 的纠正沿原子历史提交继续

TypeScript SHALL 在原 `StoredSession.investigate` 循环处理 workflow/loop 调查的正常无工具 stop，保留原 request.result，并以同一次 Journal active commit 追加非空 assistant 正文及固定 system 运行时反馈、清除原 turn.request。空正文只保留在 request.result，不追加空 assistant。反馈 SHALL 使用既有 ModelMessage system 分支，不创建 input、submission、工具回执或额外运行状态；固定完成义务与 end schema 继续随原调查冻结。共同反馈文本、触发范围及预算规则见根 [workflow-channel](../../../../openspec/specs/workflow-channel/spec.md)。

#### Scenario: 已保存结果后阻塞或关闭
- **WHEN** 普通文本结果已经保存，后续异步授权未知、撤权、取消、调查提前到期或 session 关闭使执行资格失效
- **THEN** 授权前后复核原 request.owner/turn 的较早期限，同时到期与授权拒绝或未知时按 deadline 收尾；不提交迟到纠正；可恢复的授权阻塞和本地关闭经显式 resume 继续原结果，已保存停止和终态保持最终决定

#### Scenario: 三个纠正提交边界重开
- **WHEN** 在原结果保存后、纠正历史提交后或下一冻结请求保存后重开
- **THEN** 只完成原位置的剩余工作，正文和反馈不重复，既有成功工具不重执行，原模型/工具次数、期限和请求 attempt/压缩事实保留

#### Scenario: 纠正历史触发完整上下文预算
- **WHEN** 纠正正文及反馈使下一模型请求达到完整输入预算
- **THEN** 沿既有闭合前缀与阻塞压缩机制处理，固定 system 完成义务和 end schema 保留；无法合法压缩时按 context-budget 收尾，不为纠正重置或增加额度

### Requirement: Node timeline 版本与提交边界

TypeScript SHALL 以同一 JSONL 批次身份表示业务 head，保存独立 UUID、原 branch 与不可变前驱。Journal SHALL 在原 Promise 提交队列中构造候选，并在完整写入后一起发布记录版本、消息索引与 current。旧可变记录 SHALL 通过共享不可变 AVL root 保留版本，不给每个 head 保存一份完整 Map；热候选和 timeline 索引 SHALL 复用该不可变结构，按写集与受影响约束校验；逐行冷重建、首次热计划建立与必要历史/摘要闭包仍执行完整范围检查，成本由独立 D-J01 证据记录，不宣称所有提交或冷重建均为 O(log N)。共同行为见根 [timeline 增量](../../../../openspec/specs/timeline-branches/spec.md)。

#### Scenario: 完整行伪造安全点
- **WHEN** 冷重放发现 point 元数据把活动 turn 或尚未由父级保存的 child 终态标成安全边界
- **THEN** 以与正常追加相同的记录解释拒绝损坏批次，不向公开安全点列表发布该位置

### Requirement: TypeScript 固定历史与稀疏范围投影

TypeScript SHALL 以 History.ref 定位共享平衡分块消息 root 和固定边界。冻结请求保留自己的摘要和 notes；范围查询只读取选中区间，已替代正文中的外部输入、停止说明及具体 prepared/evidence 读取义务使用同版本稀疏引用取得。摘要 SHALL 从原消息的 callRefs 解析调用归属，不从全 conversation 调用顺序切片。索引不另存文件，并在日志重放中增量重建。

#### Scenario: 共享末块后追加及摘要采用
- **WHEN** 分支在同一历史 root 上追加，或没有新增消息却采用另一摘要
- **THEN** 追加只复制索引末端路径；旧冻结请求、消息游标及原采用状态不改变，当前摘要不成为历史前驱

### Requirement: Promise 分支资格和显式续行

TypeScript SHALL 通过 Session.submit 的 branchId/continuation、Session.cancel 的 branchId/turnId、Session.safePoints、Session.rewind 与 Session.messages 的 branchId/head 承接共同合同。新 interactive/workflow 接纳和取消必须显式绑定 branchId；原 requestId 重试先找回原输入。授权 await 后 SHALL 在原串行提交闭包复核捕获的 seq 与完整 branch/head；rewind 不创建执行 job。workflow continuation SHALL 新建 submission，复用种子的 parsed/checkpoint/progress，按原 owner 只读接纳种子闭合事实，重新计量新执行预算。

#### Scenario: 授权等待被新提交超越
- **WHEN** rewind 或取消在授权等待期间被另一项接纳或分支切换超越
- **THEN** 原提交返回竞争错误，不把检查结果应用于新分支；幂等回执重试仍重新授权并只返回原结果

### Requirement: Node HTTP 查询按实际固定范围授权

TypeScript 的 openSession SHALL 检查主体及锁定基础来源/model 的 read/cancel 权限，具体工具资源 SHALL 由各查询的固定历史闭包重新检查。HTTP messages、输入/SSE/原 requestId 重试与 rewind 不得先读取 current view 来决定能力或响应状态；current session 查询仍按 current 所需来源授权。

#### Scenario: 较晚工具资源失权但旧输入可读
- **WHEN** 同一分支 prefix 已终结，suffix 工具资源随后失权，调用方请求原 prefix 输入、SSE 或固定 head 消息
- **THEN** SDK 和真实 HTTP 都按 prefix head 交付；suffix 输入及 current session 仍被拒绝，不能由 handle 定位或路由中的前置 view 把 suffix 义务带入 prefix

### Requirement: TypeScript Journal 写集候选与反向完整性

TypeScript Journal SHALL 在原 Promise 队列内从已验证不可变前缀派生候选，使用现有 RecordTree 共享记录及 timeline 索引。热校验 SHALL 覆盖写集与其影响的既有约束，包括缺失引用的新建、分组成员和值变化、冻结请求、调用配对、输入/turn 边界与 compaction 来源。原完整校验 SHALL 保留用于逐行冷重建和独立物化差分。共同语义见[根存储等价性增量](../../../../openspec/changes/archive/2026-10-27-optimize-journal-candidate-validation/specs/multilanguage-sdk/spec.md)。

#### Scenario: 新成员影响旧请求或旧工具历史
- **WHEN** 批次增加旧 requestRef 的 attempt、增加已终结 conversation 的调用，或改变旧请求依赖的 conversation/compaction/input
- **THEN** 原请求、工具配对及摘要来源的相关约束重新检查，与完整校验返回相同错误，不能因原记录不在写集中而通过

#### Scenario: 私有候选没有完成发布
- **WHEN** 候选校验失败、追加半行失败或完整行写完后丢失回执
- **THEN** 记录、timeline 索引、校验依赖与原提交序号保持原版本；新进程从原完整日志逐行重建决定已持久事实

#### Scenario: 成本证据分开记录
- **WHEN** 验证 attempt、request result 和 input terminal 等常规更新
- **THEN** 分别记录候选与索引的访问/分配、校验闭包与正文访问、完整重建及真实文件耗时，不以消息索引计数代替整次提交成本

### Requirement: 原生 provider 目录与冻结身份

TypeScript SHALL 用 ServerOptions.providers 与 Provider/ProviderProtocol 结构类型装配唯一接入目录，generation/role 与 Access.model 使用字符串 key。Request.model SHALL 与原锁定配置及 wire payload 的映射一起校验，完整校验及按写集增量校验 SHALL 拒绝更改既有请求身份。

共同合同见[根 change](../../../../openspec/changes/archive/2026-10-27-use-provider-model-identity/proposal.md)。

#### Scenario: 模型目录项使用不同 wire 名
- **WHEN** 调用方选中包含额外斜线的目录 key
- **THEN** 授权与 Request 保留原字符串，异步协议仅接收原 Provider 和锁定 wire payload

### Requirement: Promise usage 快照与派生事实索引

TypeScript SHALL 使用逐字段 finalFields 和单一合并函数验证累计观测。Journal SHALL 由原提交写集派生共享的只读事实索引，随原 State 在完整写入后发布，冷重放由原 JSONL 重建；不得逐历史 head 重扫完整记录、持久累计账本或在 rewind 时丢弃真实调用。Session.usage SHALL 在 await 授权前捕获相同索引与 commitSeq，仅校验基础 session 读取及归属，不加载证据附件或恢复业务。

共同合同见[根 change](../../../../openspec/changes/archive/2026-10-27-add-token-cache-statistics/proposal.md)。

#### Scenario: 授权等待期间提交计量或切换分支
- **WHEN** 读取固定快照后另一次提交更新 attempt 或 rewind
- **THEN** 旧响应仍标记原 commitSeq 并只统计其原事实，后续查询读取新边界

### Requirement: 结构化服务错误传播
TypeScript SHALL 以公开 `ServiceError(code, status, details?)` 表达服务错误。`details` SHALL 是有限 JSON object；错误没有公开定位事实时 SHALL 省略该字段。HTTP 错误体、SSE 终态、`Submission.wait()` 结果及 `findInput()` 历史投影 SHALL 保持同一 code/details。已接纳失败的 details SHALL 与首个 stop 一起持久化，恢复读取不得重新推导或覆盖它。工具错误 SHALL 将同一 details 保存在原 ToolCall 事实和 `toolFacts()` 投影中；存在 details 时模型回执为结构化 JSON 错误对象，不新增日志。

SDK SHALL 只构造既定约束所需的定位字段，不暴露工具参数或结果、凭证、私有路径及未授权资源是否存在。一般异常 message SHALL NOT 被用作 details。

#### Scenario: 接纳后的结构化失败与冷读取
- **WHEN** SDK 接纳输入后以带 details 的 `ServiceError` 结束，并在服务恢复后从历史读取
- **THEN** `Submission.wait()`、SSE result 和 `findInput()` error 返回相同的 code/details，且无 details 的错误继续省略该字段

#### Scenario: 工具拒绝保留原调用事实
- **WHEN** 工具创建因材料读取拒绝或会话工具范围拒绝而失败
- **THEN** 原调用回执与 ToolFact 保留结构化 details；父执行继续处理后续调用，且回执不含工具参数、结果正文或异常 message

### Requirement: Node 数据卷 OS 独占锁
TypeScript SHALL 在 `createAgentServer` 访问任何 Journal 前，为 realpath 后的数据卷持有基于 `node:sqlite` 的 `BEGIN EXCLUSIVE` OS 锁，并保持至所有 session 与 Journal 关闭后。锁文件仅用于 SQLite 文件锁，不存储业务记录，关闭时不得 unlink。进程内卷集合 SHALL 保留作快速冲突检测；SQLite busy/locked 错误 SHALL 通过错误码识别并映射为 `volume-already-open` 409 和 `{constraint:'storage-owner'}`。其他 SQLite 错误 SHALL 映射为不含底层 message 或路径的 `storage-failed` 503，不得误报卷占用；卷目录创建与 realpath 的原有错误语义保持不变。

#### Scenario: 同卷进程冲突和符号链接别名
- **WHEN** 一个进程已创建服务，另一个进程用同一路径或其符号链接别名创建服务
- **THEN** 后者在 Journal 打开、尾部修复或恢复前得到 `volume-already-open`，且既有日志字节不变

#### Scenario: 正常关闭、构造失败和进程终止
- **WHEN** Runtime 正常关闭、构造阶段失败或 OS 终止 owner 进程
- **THEN** 锁在所有 session/Journal 清理后释放，后续 Runtime 可显式恢复原 JSONL；持久 SQLite 锁文件保留以避免 inode 替换竞态

### Requirement: Recover 固定 session 对象快照
TypeScript SHALL 以结构性 storage gate 协调目录扫描、原加载 Promise 捕获及目录 rename/注销，单 Journal 加载与首次初始化由每 key 生命周期队列持有。gate SHALL 返回包装的 pending，不等待其完成或 per-key 队列；删除可在 key 队列内申请结构门，但 gate 不得反向等待 key。`createSession` 对既有同 ID 对象幂等返回且不覆盖首次 metadata；`openSession` 仅打开已初始化 session，缺失时返回 `session-not-found`/404，不创建 Journal 或恢复工作。recover/list SHALL 在 gate 内将原 Promise 绑定为初始化快照结果，在 gate 外等待，不能等慢加载后再用已变化的 init 纳入后来首次创建的对象。删除使旧对象永久失效，recover 不按 ID 接管替换对象。close SHALL 禁止新操作，在 gate 外等待已登记生命周期队列及删除任务，再等待 session 的恢复/执行全部收尾、关闭 Journal 并释放卷锁；冷加载在 close 后完成时先关闭新 Journal，不安装新的 StoredSession。目录扫描与 rename 仍是串行的结构性 I/O。

#### Scenario: 冷 open 与显式恢复
- **WHEN** 打开含未完成工作的 session，但宿主尚未调用 recover 或 session.resume
- **THEN** 查询不恢复或执行工作；宿主显式调用恢复入口后才按原 StoredSession 与冻结请求继续

#### Scenario: 授权期间删除并同 ID 重建
- **WHEN** recover 已固定对象快照并阻塞在 A 的 execute 授权，B 被删除并以相同 ID 重建、接纳输入后 close
- **THEN** 放行授权后，旧 recover 不调用新 B 的模型、不改变新 B 的 Journal；新 B 仍可通过后续显式 resume 完成原输入

#### Scenario: 扫描 I/O 与 close 竞争
- **WHEN** recover 的目录扫描仍在进行时调用 close
- **THEN** close 等待扫描 I/O 收尾后释放卷所有权，扫描不会在关闭后加载/注册 session 或恢复执行

### Requirement: 按 channel 实现身份与显式 session 重绑定
TypeScript SHALL 通过 `ServerOptions.implementationHashes[channel]` 固定 channel 实现身份；session 初始 `init` 不得被重写。`createSession` 对既有同 ID 幂等返回，`openSession` 缺失时 SHALL 返回 `session-not-found`/404 且不得创建 Journal；查询/open 不调度，只有宿主显式 `recover()` 恢复可恢复工作。Session view SHALL 包含 `implementation:{boundHash,availableHash,compatible}`；兼容性只比较该 channel hash 及已冻结 provider/tool 定义的可用性，不调用 channel 回调或读取凭证、skills、MCP。

SDK SHALL 在 Session 暴露 `rebind({expectedHead,implementationHash})`，HTTP SHALL 暴露 `POST /channels/:channel/sessions/:sessionId/rebind`。该操作需要当前 configure 授权；仅 interactive 初始或 turn 已收尾且无在途/排队输入、未完成子项、工具事实、loop 调度和辅助提交时，可追加新的 `binding:<id>` 快照并切换 `bindingHead`。hash 不等于当前 channel hash 时返回 `implementation-conflict`/409；缺少当前 channel 返回 `implementation-unavailable`/503；kind 不支持返回 `unsupported-capability`；head 过期返回 `stale-branch`/409；有未完成工作返回 `session-busy`/409。重绑定不恢复、不取消、不改历史，只影响未来输入，并按新 channel 配置重新授权主 conversation 工具。旧 input/request/source/usage 与其工具事实和材料来源 SHALL 从原 binding 解析；rewind 继承目标截点 binding。首版不迁移 generation、workflow 或 loop。

#### Scenario: 兼容性查看不运行 channel 装配
- **WHEN** 已创建 session 后 skills 目录不可读或已移除，调用方查询 session view
- **THEN** view 仅报告冻结 hash 与当前已装配 provider/tool 定义的可用性，不读 skills、不调用业务回调或解析凭证

#### Scenario: rebind 与输入接纳竞争
- **WHEN** 输入在重绑定检查前已接纳，或已授权等待的输入在 rebind 后才提交
- **THEN** 前者令 rebind 返回 `session-busy`；后者必须按新的 binding 重新准备/授权，不能以旧默认选择接纳

#### Scenario: 冷读取旧绑定的历史事实
- **WHEN** session 重绑定后旧 channel 实现移除旧 model/tool/target，并追加新输入；随后关闭并重新打开 session
- **THEN** 新请求使用新 binding，旧历史/usage/tool facts 按各自 input binding 读取，冻结请求保持原 payload，冷校验不要求新配置解释旧 request 或 child
