# SDK 三层边界与配置概念逐文件审查

本轮按用户补充要求，只分析代码与设计，不运行测试、探针、构建、打包或 SDK 示例，也不修改实现。基于 `cd49e18199f5ac950addbd37648f0f79485a1f94` 和当前工作区。沿用三位 Sol 分别逐文件阅读三语言源码，主代理复核接口、概念链和跨语言结论。上一轮的动态结果不作为本轮新增发现的运行证据。

**整改的顶层边界应是公开 SDK、内部核心、外围集成与脚手架。** 上一轮给出的 session/runtime/context/storage 等目录，只适合作为核心内部的职责划分。当前根 index/lib/__init__ 虽限制导出，公开合同仍大量定义在 core 实现中；部分 HTTP adapter 又反向读取内部信息。需要同时改变定义位置、依赖方向和数据含义，单纯搬文件不够。

按本轮补充意见，模型请求实现统一放在 `llm/`：接收已经组装好的上下文，对接 LLM 服务并返回模型事件/结果。agent 核心从 timeline 选择历史、组装上下文并冻结请求；持久 request/attempt 与结果采用也由核心负责。`llm/` 是内部实现的独立职责目录，不增加第四个产品层，也不新增公开 request 资源。下文目录建议据此修正，替代上一轮将模型连接实现散放在 integrations 的建议。

本报告是静态审查和整改设计，未宣称已实施三层重构。源码可达路径与运行复现分别陈述，新增问题均未动态验证。

阅读期间外部工作又修改了多语言 core/history/protocol 等文件，并新增另一份架构审查记录。本轮没有写入这些实现，已追读变更区段；覆盖口径为完整生产源码加后续增量，而非把最初读到的文件当成最终版本。保留了一份 [64 个源文件的只读快照及 hash 清单](/var/folders/gm/lzn3ylzx4lz7mx29lftngdz40000gn/T/solaris-static-source-20261102-e9zb_zv3/manifest.json)。源码仍可能继续变化，下文使用函数名定位；详细语言记录保留各自校准时刻。

当前已看到的调整包括 TS 归属解析收拢与公开历史筛选、三语言有效前缀/绑定投影、Python resume 登记与 MCP 取消清理、部分协议停止事实处理。它们说明旧问题路径正在改变；本报告不把上轮反例自动沿用为当前缺陷，也不将“代码已改”登记为修复已验收。

## 设计依据与当前范围

优先依据是本轮用户明确的三层要求，以及根 OpenSpec 的共同语义。根 docs/design 解释架构与取舍；语言 spec/docs 解释实现；presentation 只作叙事参考，不能反向登记当前 API。

当前工作树 presentation 仍含 endpoint 二段引用、roles/modelTools、steer/interrupt、hooks、额外 wire 协议等写法；根当前合同已采用 provider/model、普通 configurations，并明确多项能力尚未交付。不能以“最新修改的 HTML”代替行为合同，也不能借整改补入这些未来能力。本文保留已有持久接纳、当前授权、停止优先级、冻结请求、工具配对、显式恢复和四类 channel 的差异。

还需更正两处概念表述：

- [系统依赖图](/Users/lordcasser/workspace/projects/solaris-agent/docs/design/runtime/01-system.md:37)画成 Storage → Model；实际模型调用由执行核心组织，存储不调模型。候选构造与持久提交有先后关系，不形成存储对模型的依赖。
- presentation 将“core 中判断 channel 类型”列为越界。应禁止核心识别告警、SQL 等业务名称；四个已支持 kind 的有限执行分支属于当前核心语义。不能为消灭这些分支新增插件协议或四套互不共享的引擎。

session 是持久归属与提交范围；数据卷的单 owner 锁是进程资源。presentation 的“session 是一次租约”不能用来解释会话寿命，关闭 owner 不删除持久 session，也不使原输入成为新工作。

## 三层怎样分

### 公开 SDK 层

这一层定义宿主和消费者可以依赖的合同，并提供现有薄句柄。分清四种公开界面：

| 公开界面 | 调用者及内容 | 不应夹带的内容 |
|---|---|---|
| 装配定义 | 宿主定义四类 channel、provider 目录、工具、服务选项 | Journal、内部 record key、活动任务、HTTP Request |
| 运行句柄 | AgentServer、Session、Submission 的创建、提交、读取、观察、控制与关闭 | StoredSession/Runtime 构造器、任意记录修改、调度器本身 |
| 宿主扩展合同 | Authorize、CredentialResolver、ProviderProtocol、ToolContext/handler、WorkflowContext/callback | 全部可变 server/session、通用依赖容器、任意提交日志的能力 |
| 公开数据 | InputView、SessionView、配置 options/values、消息/活动/用量/事实分页等 | 私有指令、skill 正文、凭证、内部存储编码；受支持的 response 内容按原授权合同交付 |

HTTP 资源是这些合同的一个远程适配面；不是 SDK 公开界面的全部。工具事实读取和 workflow 回调等只在原生 SDK 中存在，不能为追求接口一一对应额外增加 HTTP 资源。

公开契约模块不导入 core、Journal、具体 HTTP 框架或具体模型客户端。已有 AgentServer/Session/Submission 继续作为薄句柄，不再外包一套同名 facade/proxy。创建工厂作为装配入口，可以连接核心和默认集成；它与纯契约模块分开。对外仍是一个受支持的包入口，目录拆分不自动新增公共产品 API。

### 内部核心层

核心拥有状态与执行语义：session 生命周期、输入归属和绑定、接纳、队列、对话/turn 推进、模型与工具调用的持久阶段、workflow/loop、委派、上下文投影、停止恢复、当前授权与公开结果投影。

JSONL、附件、不可变索引、候选校验和卷锁仍是当前核心的内部实现。只有一个 JSONL 后端，不必为三层分目录新增公开 Storage 接口、数据库框架或存储插件。

agent 核心负责从 timeline 取得带身份与来源的历史，完成有效前缀选择、指令/材料/工具组装、压缩决策和请求冻结，再调用 `llm/`。这里的 timeline 指现有执行历史及其来源关系，不要求增加一份时间线存储。`llm/` 统一承接已组装上下文到 LLM 服务的请求实现：模型 wire 映射、请求编码、连接发送、流解析和用量/错误转换。它不读取 session/timeline，不选择历史，不执行工具，不推进 turn，也不写 request/attempt 记录。

核心只使用模型调用合同，不选择具体 Chat Completions 默认实例；现有模型扩展端口继续保留，默认实现由创建工厂装配到 `llm/` 的调用边界。模型相关的实现按这条完整调用职责集中，不按 ModelRequest、payload、protocol 等数据名分成多个目录。

一个 session 仍只有一个提交所有者。拆模块后复用其提交、快照和 invocation 资格，不能让每个模块复制 job/child/stop 状态或再开一条业务提交队列。

### 外围集成与脚手架层

这里需要区分可复用集成与部署应用，二者都在核心之外：

| 内容 | 责任 |
|---|---|
| HTTP/SSE adapter | 路由、框架对象、authenticate、序列化、状态码、写出背压、心跳和断连 |
| MCP adapter | 官方客户端连接、schema 核对和绑定；转成现有工具合同 |
| examples/main | 环境变量、演示业务 channel、演示主体/IAM、监听地址、启动恢复与退出信号 |
| Docker、scripts、发布材料 | 构建与部署、实现产物 hash、开发/合同验证；不进入业务执行语义 |

可复用 adapter 可以随 SDK 提供，也可以有明确子路径；“位于外围”不等于必须拆新包。MCP 继续按需安装。模型请求实现集中到 `llm/`，不与 HTTP 服务路由或 MCP 工具连接混为外围 adapter。Python aiohttp 同时服务模型客户端和 HTTP 服务端，不能只移走 http.py 就声称移除了其依赖；Rust axum 和 Node HTTP 的框架类型也不应进入核心合同。是否再拆可选依赖是另一项具体打包决定，本轮不新增开关。

```mermaid
flowchart TB
  Host[应用与启动脚手架] --> Assembly[SDK 创建工厂与默认装配]
  HTTP[HTTP 与 SSE adapter] --> SDK[SDK 运行句柄]
  Host --> SDK
  Assembly --> SDK
  SDK --> Core[核心命令与查询]
  Core --> Context[核心从 timeline 组装并冻结上下文]
  Context --> LLM[llm：已组装上下文到 LLM 服务]
  LLM --> Provider[LLM 服务]
  LLM --> Result[模型事件与结果]
  Result --> Adopt[核心采用结果并提交事实]
  Core --> Tools[公开工具合同]
  MCP[MCP adapter] -. 实现 .-> Tools
  Assembly --> LLM
  Assembly --> MCP
  Core --> Store[内部记录与 JSONL 存储]
```

HTTP 只依赖支持的 SDK 方法与 DTO；MCP adapter 实现工具合同；`llm/` 实现模型调用合同。核心不导入 HTTP、启动脚本或演示业务。公开 DTO 与核心 record 可以引用同一叶子数据类型，但不能直接把核心 record 宣布为公开 schema。

## channel、session、model 的概念边界

### channel 是部署定义，不是运行对象

channel 定义四类执行形态、业务输入输出和能力上限；它还承载宿主回调。多个 session 可以使用同一个定义，但不共享执行历史或授权结果。

四类的固有差异应清楚留在合同中：generation 单输入、无 conversation；workflow 由程序 checkpoint 推进；interactive 保存持续主 conversation 与逐输入 turn；loop 保存调度并反复接纳独立 workflow 输入。loop 不需要新建通用轮次实体，workflow 也不需要总控模型。

channel 中几处容易混淆的名字分别是：

| 当前字段 | 实际含义 |
|---|---|
| channel.instructions / knowledge | 共同业务指令与固定参考材料 |
| generate / conversation / execute.configurations[name] | 该调用位置的模型引用、职责指令、采样/上下文预算及适用工具/end |
| channel.tools / delegation | 工具上限与委派能力，不是已授予的当前执行许可 |
| channel.configuration | 宿主允许会话选择的选项和范围，包含私有预设值；不是当前选择 |
| configuration options/values | 对外投影的候选元数据与会话默认选择，不是完整 channel 定义 |

`execute.configurations` 是普通具名调用设置；不恢复 role/agent 实体。公开示例继续在具体 channel 中填写调用设置，不抽出一个独立公开 request_config 资源。

### model 配置必须拆成四种含义

| 名称 | 内容与所有者 | 何时固定 |
|---|---|---|
| Provider 接入与目录 | id、wire 协议、baseUrl、auth 方式/credentialRef、models 目录；宿主装配 | 服务采用定义，session/binding 保存所需非敏感依赖 |
| 模型目录项 | id、wireModelId、contextTokens、maxOutputTokens；不含业务指令 | session/binding 固定对应能力与映射 |
| channel 调用设置 | 完整 provider/model 引用、instructions、sampling、context；适用位置另含 tools/end | 原定义随 session/binding 保存；输入固定允许的选择 |
| 冻结模型请求 | requestRef、原输入归属、目录身份、canonical payload/历史边界、工具 schema、输出预留等 | 首次持久准备时；所有 attempt 使用原请求 |

`ProviderProtocol` 是宿主扩展端口；`ChatCompletions` 是具体实现。`ModelPayload` 是 SDK 的 canonical 模型消息结构，仍需 adapter 转换成供应商 JSON，不能因为变量名叫 payload 就当成已完成 wire 编码。

`ModelRequest` 还包含本次解析的 secret，是单次派发的内存参数，不是持久 Request record。credentialRef 可以冻结，secret 只能派发前解析，不进入模型上下文、公开 DTO 或 JSONL。目录身份与 wireModelId 分开：授权、统计用完整目录 key，发送时使用对应 wire 名。

这些是数据含义，不是四个目录。`llm/` 的输入是核心已经组装好的 canonical 上下文、本次采用的模型/采样设置及发送所需的凭据和取消信息；输出是模型事件、结果或调用错误。timeline、session 和持久请求记录不作为它的输入。canonical 到供应商 wire 的转换属于 `llm/`；从 timeline 到 canonical 上下文的转换属于 agent 核心。

### session 结构有三个视角

| 视角 | 所有者与职责 |
|---|---|
| 公开 Session 句柄 | 绑定会话与主体，提供受支持操作；不是一个可写 records 容器 |
| 私有持久聚合 | init、binding、默认选择、inputs、conversation/turn、requests/attempts/calls、workflow/loop、历史与分支等实际事实 |
| 私有运行态 | 已加载句柄、提交队列、job/child task、epoch、signal、定时器、观察者、临时 partial 和 I/O 所有权 |

SessionView、InputView、activity、usage 是公开读取结果。它们从事实与本地运行态投影，不是另一套执行状态机；不能持久保存一份“给前端用的进度真相”来与原记录同步。

持久结构里应明确的关系：

- init 保存最初归属、kind 和初始快照，后续 rebind 不改写它。
- binding 保存显式接受的部署定义与实现身份；初始 binding 可以继续由 init 解释，不新增一条重复初始记录。
- 会话 defaults 只决定未来输入的选择；输入接纳在同一提交里固定自己的 binding 与 values。
- Input.content/parsed 是业务数据；bindingId、configurationValues 等是 SDK 元数据。业务 JSON 中恰好有同名字段，也不能获得元数据意义。
- conversation 保存历史、出生工具上限、父子归属和当前 turn；turn 是一轮处理，不等于 session、submission 或 request。
- Request 是一次逻辑模型请求；attempt 是它的一次实际发送；ToolCall 是一个已接纳工具调用，和 provider 连接不是同一对象。
- workflow checkpoint 与 loop schedule 各自保存自己实际需要恢复的事实，不包装成第二种通用 run/task。

### 冻结时点

| 边界 | 固定的事实 | 仍须当前检查 |
|---|---|---|
| 服务装配 | channel/provider/tool 定义与宿主回调引用 | 后续主体授权与凭证 |
| session 初始化 / rebind | 私有配置/内容快照、允许依赖、实现绑定 | 当前授权；rebind 的安全点/空闲资格 |
| configure | 后续输入默认选择 | 本次 configure 权限及选中模型/材料权限 |
| 输入持久接纳 | 业务内容/解析、原 binding、选择、身份、期限 | 提交资格与接纳时当前权限 |
| turn 启动 / child 出生 | 原输入、工具交集/出生上限、父子归属 | 当前工具/材料授权，不能扩大出生上限 |
| request 准备 | 模型身份、payload 与上下文边界、schema、预算 | actual dispatch 的当前授权、资格、期限、凭证 |
| attempt 派发 | 本次发送的记录与用量归属 | 结果采用时仍有效的 invocation 与停止优先级 |

排队不会重新选择配置；恢复不会重新组装旧请求；公开读取不会启动执行。rebind 只影响之后的新输入，不能用新 knowledge 数量解释旧物理历史坐标。

### 当前命名应收敛

| 当前实现名字 | 问题与改法 |
|---|---|
| TS LockedModel = ConversationConfig + Provider | 实际含 instructions/tools/end，不是模型目录项；更名为“已解析的 conversation 配置”，只改命名和归属，不新存一份对象 |
| TS WorkflowSnapshot 被 interactive 共用 | 共同部分属于 conversation-capable channel 快照；避免让 interactive 在概念上变成 workflow |
| TS data().init | 用 original init 加 current binding 合成仍叫 Init，使创建事实与当前有效定义混名；保持原 init 与显式 binding 解析，不再将二者无差别当初始化事实 |
| ToolCall.providerId | 实际是供应商 tool-call ID，和 Provider.id 混名；内部使用 providerCallId 一类明确名称，仍保留原 callRef 配对 |
| requestId / requestRef / ModelRequest | 分别为外部输入幂等键、内部逻辑模型请求引用、单次派发参数；公开文档和内部类型必须区分 |
| config / configuration / configurations | 分别指快照、可选策略、选择值或具名调用设置时需在函数名/参数中写清；不建立万能 Config 实体 |

这些是现有对象的语义收敛，不新增 Agent、Subagent、Task、Run、Step、ModelSession 或第二套配置服务。

## 本轮新的静态发现

### B01 公开导出门与公开合同定义层尚未分开

TS [index.ts](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/index.ts:4)直接从 core 导出工厂及 AgentServer/Session/Submission 类型；[Session](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/core.ts)本身是持有私有 StoredSession 的实现类。读取现有 [core.d.ts](/Users/lordcasser/workspace/projects/solaris-agent/typescript/dist/src/core.d.ts:434)，其构造器依赖 StoredSession，声明闭包继续引用 Journal、history、session-records 和 loop。private 字段还使 Session 类型带实现名义身份，不能作为独立结构合同使用。

这不是根入口可以直接导入 AgentRuntime 的漏洞；问题是内部实现决定公开类型。公开 handles/DTO/ports 应先在独立契约模块声明，现有实现依合同工作。Rust 可继续公开带私有 inner 的原生 struct，无须为每个方法再造 trait；Python 为实际扩展口提供 Protocol/TypedDict 或等价的明确签名，不把所有业务 JSON 变成内部 DTO。

Python 的定义函数和创建工厂大量使用 `**kwargs/**options`，实际签名藏在私有装配方法中；公开 Session/WorkflowContext 构造又要求 stored/epoch 等内部参数。Rust 的稳定控制合同大量使用 Value，且一个 Handler 同时承接 parse/render/read_output/initial/progress/advance，interactive 也要交一个多数方法没有作用的 handler。应按实际回调能力清楚表达必需项，保留同一核心执行机制，不为四种 kind 再建四个运行框架。

TS 的公开参数也没有完整表达已知规则：watch 的宽 overload 同时允许 requestId/conversationId，运行时再拒绝；WatchEvent 用一组可选 message/delta 表达所有事件。沿现有 ToolFactScope 和 InputResult 的判别联合习惯补齐即可，不再要求每个消费者加防御检查。

### B02 HTTP rewind 依赖 SDK 合同之外的旁路

TS [HTTP](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/http.ts:3)导入 core.rewindCreated；[core](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/core.ts)用 WeakMap 关联 receipt 对象身份与首次执行状态。Python [HTTP](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/http.py:294)直接调用私有 `_rewind` 取得 created，公开 rewind 主动丢掉这个值。Rust 的公开 rewind 在 JSON 中加入 created，HTTP 再取走。

三者都在为同一个 HTTP 201/200 元信息寻找出口，却没有清楚的原生 SDK 结果合同。应沿 create/submit 已有的 created 模式，让原生操作结果明确携带接纳元信息，HTTP 只序列化既有 receipt；或先统一其他状态语义。不要把 HTTP adapter 绑到私有方法、对象身份或日志编码。当前没有修改任何响应 schema。

### B03 Rust 把业务输入当作内部配置记录使用

[workflow 构造 ctx](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/core.rs)将 `input["parsed"]` 放入公开 WorkflowContext.input，供宿主处理业务。可是在 [obtain](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/core.rs)，`config_for_input(&base_config, &self.input)` 期望的却是带 SDK 冻结 configuration 的持久 input；稍后才重新读取真正的 stored.input。并发修订将配置 helper 移入 session_configuration 后，这个调用仍然传入业务 input，文件移动没有解决参数含义。

因此普通业务输入没有 configuration 时，不会按该持久输入的选择派生这份配置；业务输入碰巧有同名字段时，又会被当作执行选择解释。该错配由赋值与读取链直接可见，本轮未运行其后果。整改应先按 request_id 定位原持久输入，再派生有效配置；ctx.input 只保留业务意义。优先为这个内部边界建立不同的原生类型，不把整个业务 JSON 再解析成配置。

### B04 Rust 从已剥离身份的模型消息反查授权来源

[request_snapshot](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/core.rs)先 materialize `history::read_payload`，再按 message.turnId 和 toolCall.id 查原调用来源。[read_payload](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/history.rs)经 wire_message 投影，[wire_message](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/history.rs)已经移除 turnId/callRef 等身份。普通历史请求也没有 ask 专用的 sourceCallRefs 补齐该路径。

静态链表明这条查找会用缺失的 turn 身份，可能漏掉 response/context 的工具来源检查；本轮没有动态证实拒读结果可交付。应先从原历史记录/索引取得来源与身份，再生成模型消息。不要从 wire/public DTO 反向重建核心归属，也不新增来源账本。

### B05 Rust 即时输入与排队输入启动 turn 维护两份配置规则

[即时接纳](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/core.rs)按该 input 的配置计算 c.tools/turn.tools；[inclusion_changes](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/core.rs)把 queued 转 included 时只更新输入、turn 和消息，没有重新计算工具交集。

后续 run_conversation、prepare_request 和 execute_tool 使用 c.tools，并没有补回该输入的配置选择。静态可达反例是：前一 turn 允许 A，已排队输入冻结 tools=[]，下一 turn 仍沿用旧 c.tools。当前 IAM 若允许 A，也不会代替配置禁用它。本轮未运行反例。

“由已冻结输入开始 turn”应是同一个核心状态转换，立即启动和队列启动只决定调用时机。提取纯写集构造和配置解析，保持现有唯一提交，不加通用 reducer 框架。

### B06 模型端口与具体 wire 预算实现仍相互牵连

TS core/compaction 从具体 protocol.ts 导入估值函数；Python core 使用 protocol.estimate_input_tokens；Rust core 使用 protocol::estimate_input_tokens。三者估值都按 Chat Completions 的 wire 结构计算。可注入的公开模型端口则主要只声明 stream。

这是当前端口范围与内部依赖的耦合，不是已经交付多协议能力的证明。与 wire 编码有关的估值和实际请求编码统一归 `llm/`，核心针对已组装上下文取得估值后决定是否压缩、保留哪些历史及冻结什么请求。估值不授权 `llm/` 读取 timeline 或自行删改上下文。默认实现由工厂装配；当前只有一种内置 wire，不为未来协议预建 provider 插件注册平台或估值策略体系。

### B07 公共配置、内部绑定投影与文件加载共处定义模块

Python config.py 同时定义公开 Channel、校验部署/provider、解释 binding_snapshot 与 input execution_config；TS channel.ts 定义 channel 又校验 Provider 和解析 wireModel；configuration.ts 同时处理公开选项、选择投影与同步 skills I/O；Rust config/session_configuration/core 三处分别定义、冻结和应用同一配置概念。

按前面的四种 model 含义和冻结时点拆职责：公开声明属于 SDK 合同，纯规则与记录投影属于核心，skills 文件快照属于核心 I/O 边界。规则可以复用，冻结时点不能合并成一个万能 config 函数。保留跨字段预算与引用验证；不删除不同边界所需的检查。

同一 provider 还会在多个角色和可选模型位置重复展开整份目录。可以在同一 binding 内保存一次冻结目录，调用设置继续用完整 model key 定位。这里是存储表示和解析所有权的收敛，不应混入“改变哪些目录变化会阻塞恢复”的语义变更；当前语言文档说明了整目录核对，保守粒度是否收紧需独立评估。

### B08 公开工具合同、系统工具和 MCP 连接描述混置

TS tools.ts 同时包含作者 ToolConfig/ToolContext、schema parser、内建 end/read_artifact/委派工具及其 spec；通用 ToolSpec 又带可选 mcp 字段。Python/Rust 的工具定义与内建解析也散在公开 config、core 和 adapter 之间。

需要分开作者合同、核心系统工具语义和 MCP 客户端实现。MCP 的非敏感连接配置必须保留冻结与恢复核对，不能为“去耦”直接删除；只是它的具体附加类型不应定义所有普通工具。沿现有 Tool 调用合同装配，仍只有一个执行门，不新增系统工具框架。

### B09 运行态可见性与公开观测数据尚缺明确交付界限

activity/facts/usage 都应是核心读侧投影，其输出是公开 DTO；HTTP/SSE 是传输。本轮保留 Python activity.py 现有用户改动：[activity item 新增 key](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/activity.py:197)直接交付内部 conversation key，并用它映射应用 planner direction。

这段代码没有被本轮修改。它说明应用关联信息正在通过内部键穿过公共边界。需要明确这是共同 SDK 应提供的稳定关联标识，还是应用自己的关联数据；不要把 child 的内部存储键格式当成已承诺的业务 direction 协议。若确属公开增量，应按根合同与三语言范围处理，不能只靠 Python 的一个 projection 字段形成事实 API。

### B10 开发脚手架的概念和分发边界不一致

TS [main.ts](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/main.ts:10)包含环境变量、演示主体、演示 channel、HTTP listen、recover 和进程信号，且 [package files](/Users/lordcasser/workspace/projects/solaris-agent/typescript/package.json:18)整体发布 dist/src。Python/Rust 的同类入口已经放在 examples，Docker 再选择它们。

TS main 应归 examples/应用装配，根 SDK 不承载演示服务本身。三语言 hashArtifacts/hash_artifacts 是部署产物辅助工具，和保存模型/工具证据的 artifact 存储不是同一概念；Python/Rust 同名 artifacts.py/rs 实际只做实现 hash，TS artifacts.ts 则做 session 大正文存储。应按职责明确命名与位置，避免把构建 hash helper 和业务证据 storage 合成一个通用 artifacts 服务。

### B11 Python 局部循环 import 已影响另一条协调路径

[delegation.dispatch](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/delegation.py)只在 conversation_create 分支内执行 `from .core import _messages`；同一函数的 conversation_message ask、目标为 interactive main 时，直接调用 `_messages(...)`，并没有经过该导入分支。

按 Python 局部名绑定规则，这个名字在 dispatch 内是局部变量，ask 路径使用它时尚未赋值。静态预期为 UnboundLocalError；本轮没有运行该路径，不声明最终工具错误投影的具体结果。并发修订后该导入/调用关系仍在。

纯消息构造应与现有 context/history 内聚并正常导入，不能让核心顶层 import delegation、delegation 再从某个条件分支回取核心助手。不要用捕获异常、重试或懒导入包装掩盖依赖环。

### B12 Rust 用 HTTP 状态码决定核心阻塞原因

[Error](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/error.rs:5)要求宿主错误带 status；core 的 loop 定时接纳在 authorize_configuration 失败后按 `error.status == 403/503` 选择 authorization-revoked/unavailable，并调用 block。HTTP adapter 反而直接透传这个字段。

这已使传输数值成为核心决策输入。核心应依授权语义和错误 code/category 决定持久执行结果，HTTP 层再映射状态码；可以复用现有 Allowed/Denied/Unknown，不把全部业务错误码改成巨大 enum，也不新增错误分类服务。本轮没有修改公开 Error。

## 目标目录与内部界面

下面是职责布局，不是一次生成全部文件的要求：

```text
src/
  index                         支持的根导出
  create                        薄创建工厂与默认装配
  api/
    channel                     四类声明、配置选项与宿主 callback 合同
    server-session-submission   公共句柄与操作合同
    model                       Provider/模型目录、模型调用扩展合同
    tool                        工具作者合同
    views-errors                公开 DTO、稳定错误数据
  core/
    service                     服务资源、会话装配与目录生命周期
    session                     records、原输入归属、binding、接纳、停止与恢复
    execution                   conversation、workflow/loop、持久调用阶段与结果采用、delegation
    context                     从 timeline 组装上下文、来源/前缀选择、compaction、请求冻结
    projection                  activity/messages/facts/usage 等只读结果
    storage                     Journal、响应 codec、附件、卷锁与索引
  llm/                          已组装上下文 → LLM 服务；统一模型请求实现
                                wire/请求编码、发送、流解析、用量/错误转换及 wire 估值
  integrations/
    http                        仅依赖公开句柄与 DTO
    mcp                         仅装配工具合同和连接生命周期
examples/                       业务示例、环境变量、监听和信号
scripts/                        开发、发布与合同验证脚本
Dockerfile                      部署选定的 examples 应用
```

Python/Rust 采用本语言惯用的模块组织，不复制文件后缀或类结构。Rust 保持私有 core 模块与显式 pub use；Python 不因模块可导入就宣称内部 API 受支持。api 模块只形成必要的公共合同，不按每个 DTO 建一个文件，不新建 common/shared/utils 桶吸收所有东西。

`llm/` 只按模型请求职责集中现有实现，当前不预设 request/protocol/provider/transport 多级子目录。request/attempt 的持久记录留在核心 session/execution；它们表示可恢复执行事实，与 `llm/` 的单次网络调用生命周期不同。核心重试复用冻结请求，不再次从 timeline 组装。

内部主要界面收敛成下面几种实际关系：

| 调用关系 | 输入与输出 | 所有权要求 |
|---|---|---|
| 原输入归属解析 | records + conversation/request/call 标识 → 原持久 input/binding | 纯读取，不 fallback 到当前默认配置 |
| 有效配置计算 | 原 binding + input 固定选择 → 本输入的有效设置 | 不解释业务 parsed JSON，不修改原绑定 |
| 开始 turn | 原 input + 原 conversation + 有效设置 → 写集 | 立即启动与队列启动共用；不创建第二提交线 |
| 核心上下文准备 | timeline 原历史身份 + 本输入前缀/有效来源 → 冻结 canonical 上下文 | 核心选择并组装；先取得归属与授权依据，再剥离成模型消息 |
| 核心模型调用阶段 | 已冻结 request + 原期限 + 本地资格 → attempt 与结果采用写集 | 当前授权、持久派发、业务重试、停止优先级和采用资格归核心 |
| llm 调用 | 已组装上下文 + 模型/采样设置 + 本次凭据/取消信息 → 模型事件、结果或错误 | 只完成本次 LLM 服务调用，不读取 timeline、不重组上下文、不持久提交 |
| 工具 invocation | 原 ToolCall + 同源 schema/parser + 原期限 → 证据与收尾写集 | 一个资源 owner 负责绑定、执行和关闭 |
| 公开读取 | 固定 records/运行态快照 + 当前主体 → 公开 DTO | 授权使用原来源；不把私有快照直接返回 |
| HTTP 交付 | 公开操作结果/事件 + 当前 HTTP 身份 → wire | 不调用私有方法，不从内部对象身份读取状态 |

这里的箭头表示现有函数需要收窄的参数和返回值，不要求把每一行实现成新的 class、trait 或 Context 实体。提交锁、当前授权与停止优先级继续在核心强制执行，不能只在 facade 构造时检查一次。

## 逐文件阅读台账

三语言的生产实现已逐文件读取；大文件按连续区段读取。TypeScript 22 个 src 文件、Python 19 个 src 文件、Rust 18 个顶层 src 文件中的生产代码均完整覆盖，并追读期间外部修改的 diff 与新增 helper。Rust core 中大段 storage_tests 和五个 internal_tests 子文件只读边界，测试全集没有逐文件全文审查；不把测试源阅读范围计入生产实现完整覆盖。

下表每行都有实际文件阅读；“拆”表示职责边界需要调整，“保持”表示功能内聚可保留并归位。目标是职责，不要求为每行新建文件。依赖只列与分层相关的直接关系，完整语言侧台账另保留。

### TypeScript

各项均为全文读取，core/session-records/history/protocol 另追读最新增量。已有 dist 声明仅作声明闭包证据，没有重新生成；它不代表并发修改后的最新构建。

| 文件 | 当前职责和关键依赖 | 归层与处置 |
|---|---|---|
| [index.ts](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/index.ts) | 根导出，直接引用 core/http/protocol/util | SDK 根入口保持；改为导出独立合同与创建装配，集成入口明确归位 |
| [types.ts](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/types.ts) | channel/provider/ports/DTO 全在一个无 import 文件 | SDK 层，按装配定义、扩展合同、公开结果少量分组；不做万能类型桶 |
| [channel.ts](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/channel.ts) | 四类工厂/校验/冻结、provider 校验、model key/wire 解析；依赖 tools/util | 拆公开定义与核心目录解析；共用字段规则不再伪造 generation channel 校验 |
| [configuration.ts](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/configuration.ts) | 声明/选值/options、模型解析、同步 skills 文件读取；依赖 session-records/channel | 核心配置投影与 I/O 分开；公共声明类型在 SDK，冻结时点保持明确 |
| [core.ts](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/core.ts) | 公开句柄、进程与 session 资源、接纳、全部执行/恢复、读取/观察；依赖几乎全部模块 | 拆 SDK 薄句柄/创建装配与核心 state/execution/context/projection；保留一个 StoredSession/commit owner |
| [session-records.ts](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/session-records.ts) | 记录类型、归属/binding、full/增量不变量、timeline；依赖配置/history/compaction/tools | 核心 state；记录、纯解析与不变量邻接，复用当前新增 inputFor*，不扩成第二运行时 |
| [journal.ts](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/journal.ts) | 追加/回放/尾修、候选、timeline/usage/history/codec 发布 | 核心 storage；明确 session 语义候选与物理原子追加边界，不造 backend 框架 |
| [history.ts](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/history.ts) | 原历史/公开范围、冻结 payload、摘要投影与身份索引 | 核心 context 保持；公开范围与模型消息保持不同返回含义 |
| [compaction.ts](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/compaction.ts) | 闭合区间、摘要与规则；直接依赖具体 protocol 估值 | 核心 context 保持纯规则，澄清估值边界；采样/采用仍在 execution |
| [usage.ts](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/usage.ts) | 事实索引、范围和用量/覆盖投影 | 核心 projection 保持；公开 DTO 归 SDK，不新增累计账本 |
| [record-tree.ts](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/record-tree.ts) | 无外部依赖的不可变集合 | 核心内部保持，不公开为仓储接口 |
| [record-validation.ts](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/record-validation.ts) | 分组、反向依赖与增量计划；依赖 record-tree | 核心 state 校验辅助保持；与规则邻接，不成为规则插件系统 |
| [response-codec.ts](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/response-codec.ts) | 响应/工具参数物理引用编码及还原；依赖 artifact/loop/records | 核心 storage 保持；物理格式不作公共 DTO，不取消大正文消重 |
| [loop.ts](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/loop.ts) | 调度事实、轮次局部视图、时间计算 | 核心 state 保持短纯函数；定时资源仍归 execution |
| [artifacts.ts](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/artifacts.ts) | session 不可变附件写入/发布/校验 | 核心 storage 保持，不变成公共附件产品 |
| [volume-lock.ts](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/volume-lock.ts) | OS 卷锁与释放；Node sqlite/fs | 核心 storage 保持，无分布式租约 |
| [tools.ts](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/tools.ts) | 作者合同、Ajv parser、系统工具/schema、有界文本 | 拆 SDK 作者合同与核心系统语义/投影；共用现有 schema parser |
| [protocol.ts](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/protocol.ts) | Chat Completions wire/SSE/usage/估值 | 统一归 llm/，接收核心已组装上下文；端口类型在 SDK，默认实例由工厂装配 |
| [mcp.ts](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/mcp.ts) | 可选官方客户端、定义/凭据/绑定/关闭 | 外围集成保持可选 peer/subpath；沿同一工具执行合同 |
| [http.ts](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/http.ts) | Node 路由、认证、SSE/背压、状态码；依赖 core 旁路 | 外围 adapter；只依赖 SDK，合并实际重复的传输生命周期 |
| [main.ts](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/main.ts) | demo/env/IAM、recover/listen/进程信号 | 外围应用，移至 examples，SDK 工厂不自动监听或恢复 |
| [util.ts](/Users/lordcasser/workspace/projects/solaris-agent/typescript/src/util.ts) | 公共错误、JSON/标识、usage、bounded、hash 部署文件 | 按实际所有者拆公开错误/核心助手/部署 helper；不建新的通用 safe 库 |

### Python

19 个文件全文读取，core/delegation/history/mcp/protocol 加 activity 共六个变化文件另追读增量。Python 的普通 dict/callable 可以保留，但稳定控制合同应明确，不照译 TypeScript 类树。

| 文件 | 当前职责和关键依赖 | 归层与处置 |
|---|---|---|
| [__init__.py](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/__init__.py) | 支持的根导出；引用 config/core/tools/protocol 等 | SDK 根入口保持，明确只支持的合同与集成入口 |
| [config.py](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/config.py) | Channel/dataclass/工厂、provider/选项校验、clone、binding/execution 解释 | 拆 SDK 定义与核心绑定投影；统一有效设置规则，不能让同一 config 参数变换含义 |
| [core.py](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/core.py) | 公开对象、装配、记录校验、_Stored、全部执行/配置/读取、I/O | 拆三层；_Stored 状态和提交唯一，公共构造不再要求内部坐标 |
| [delegation.py](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/delegation.py) | 系统协调工具、归属/来源、等待图、任务、收尾；回向 core._messages | 核心 execution 保持能力区域；消息构造归 context，消除局部循环 import |
| [history.py](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/history.py) | 原历史、模型 payload、压缩区间/引用、公开前缀 | 核心 context 保持；新 public-prefix helper 和消息构造职责进一步内聚 |
| [journal.py](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/journal.py) | JSONL/尾修/候选/发布、异步线程边界、codec 装配 | 核心 storage 保持；显式 codec 装配替代函数身份猜测 |
| [timeline.py](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/timeline.py) | 不可变 map/sequence、记录/版本/来源索引 | 核心 state/storage 内部保持；不公开树结构、不新增持久索引 |
| [candidate_validation.py](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/candidate_validation.py) | 受影响记录选择、反查依赖与计划发布 | 核心 state 校验辅助保持；复用原子规则，不建规则引擎 |
| [response_storage.py](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/response_storage.py) | 响应/参数 artifact 编码、引用还原 | 核心 storage 保持，与 Journal 邻接；实际附件 I/O 也归内部存储 |
| [storage_lock.py](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/storage_lock.py) | OS 卷 owner | 核心 storage 保持；不是应用启动 policy，也不建立租约服务 |
| [activity.py](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/activity.py) | 活动 DTO、任务可见性与请求归属；接整个 stored | 核心 projection；收窄到固定记录/运行态摘要，复用一次来源解析，保留用户 key 改动待明确合同 |
| [facts.py](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/facts.py) | 工具事实范围、当前授权、分页/值分片 | 核心 projection 保持；Session/WorkflowContext 委托同一能力，不存第二 facts 表 |
| [usage.py](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/usage.py) | attempt 用量规则、request 查找、统计 | 核心计量/投影保持；通用身份解析不要依赖统计模块名称 |
| [tools.py](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/tools.py) | 作者 Tool/schema parser 与 bounded_text | 拆 SDK 合同/构造与核心结果投影，保留原参数和转换后参数各自校验 |
| [errors.py](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/errors.py) | ServiceError/ModelError | SDK 稳定错误合同；内部可依赖，不暴露内部状态对象 |
| [protocol.py](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/protocol.py) | 默认 Chat Completions、aiohttp 客户端/close、wire/usage/估值 | 统一归 llm/，接收核心已组装上下文；公开 stream/request/event 合同独立 |
| [mcp.py](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/mcp.py) | 按需导入的官方客户端、绑定/schema 核对 | 外围可选工具 adapter；保持同 Tool 合同，不将 MCP 状态下沉 core |
| [http.py](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/http.py) | aiohttp 路由/认证/SSE/状态码；调用私有 rewind | 外围 adapter；改为只依赖 SDK 操作结果，传输循环局部复用 |
| [artifacts.py](/Users/lordcasser/workspace/projects/solaris-agent/python/src/solaris_agent/artifacts.py) | 实际仅为部署文件/锁 hash | 外围部署 helper；明确命名，不与运行时 evidence artifact 混同 |

### Rust

18 个顶层文件的生产代码完整读取，变化的 core/delegation/history/protocol/session_configuration 另追读完整 diff 与新函数。`internal_tests.rs` 仅连接测试模块；core 的 storage_tests 中段和五个内部测试子文件没有全文阅读，不影响生产代码覆盖结论。

| 文件 | 当前职责和关键依赖 | 归层与处置 |
|---|---|---|
| [lib.rs](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/lib.rs) | 私有 mod 与显式根 pub use | SDK 根入口保持；现有物理可见性边界成立，不把内部 journal/history 公开 |
| [config.rs](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/config.rs) | Kind/Channel/Handler/Tool、schema 与 provider/调用设置校验；依赖 core::WorkflowContext | 拆 SDK 能力合同与核心纯规则，消除公开定义对执行实现的反向依赖 |
| [core.rs](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/core.rs) | 公共 ports/options/handles 与 Inner/Stored/Runtime、持久规则、执行/读取 | 拆三层，稳定控制边界用必要的原生类型；保持 Arc/Weak 与单 state owner |
| [session_configuration.rs](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/session_configuration.rs) | 选项/选值、skills 文件、已迁入 binding/input effective config | 核心 state 语义与文件读取边界；继续收窄不同输入类型，不仅移动 helper |
| [history.rs](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/history.rs) | 原历史/payload、摘要闭合与投影；已迁入 model_messages/model_history | 核心 context；来源身份先于模型 strip，明确 model 原始消息与 wire 的不同返回值 |
| [delegation.rs](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/delegation.rs) | core 子模块、use super::*、impl Stored、协调工具/来源/等待图 | 核心 execution；明确需要的 state/query/commit 访问，不新建委派引擎 |
| [attempt.rs](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/attempt.rs) | Attempt/Outcome 与 usage/finalFields、serde 校验 | 核心 state 保持局部类型，不成为公开账本 |
| [journal.rs](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/journal.rs) | Records/Arc+timeline index、同步 JSONL/codec/候选发布 | 核心 state/storage 边界；存储同步操作继续由原 owned guard 隔离，勿另造 actor |
| [timeline.rs](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/timeline.rs) | 分块 Sequence、历史/路径/资源/turn/provider-call 稀疏索引 | 核心 state 内部保持；索引随候选原子发布，不公开节点 |
| [native_codec.rs](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/native_codec.rs) | 物理记录/响应正文引用与 hash 还原；依赖 Records | 核心 storage 保持；不可与 SDK DTO/wire 变换合并为通用 JSON 转换器 |
| [usage.rs](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/usage.rs) | UsageOptions、统计和 request_identity 基础规则 | Options 归 SDK、统计归 projection、基础身份规则归 state；不让校验器反向依赖报表模块 |
| [protocol.rs](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/protocol.rs) | Protocol/ModelStream 与 reqwest/Chat Completions/wire/估值 | SDK 保留模型扩展合同；请求实现统一归 llm/，默认实例由装配根选择 |
| [http.rs](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/http.rs) | Authenticator/Axum Router、路由/查询/SSE、HTTP 映射 | 外围 adapter；框架合同留该入口，核心不按 HTTP status 作语义决策 |
| [mcp.rs](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/mcp.rs) | feature 下 RMCP 连接/参数/执行/close、凭据接口 | 外围工具 adapter，保留按需 feature；凭据端口从 core 实现定义中分离 |
| [error.rs](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/error.rs) | Error/Result、code/status/retry/details/io 映射 | SDK 语义错误；HTTP 映射归外围，不新增庞大错误实体体系 |
| [artifacts.rs](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/artifacts.rs) | 部署可执行产物/锁 hash | 外围装配 helper，和证据附件不是同一职责 |
| [volume.rs](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/volume.rs) | std File 卷锁 owner | 核心 storage 保持，Drop 所有权与 OS 锁作用明确 |
| [internal_tests.rs](/Users/lordcasser/workspace/projects/solaris-agent/rust/src/internal_tests.rs) | 验证模块连接，全文读过 | 验证脚手架，不参与公开/core 生产合同；其五个子文件仅边界阅读 |

### 包、示例、开发脚手架的阅读范围

| 文件组 | 本轮阅读范围与归属 |
|---|---|
| TS package.json、tsconfig.json、Dockerfile、main.ts | 全文；分发/构建/应用入口，dist/src 全量打包使演示 main 混入 SDK 产物 |
| TS scripts/check-bigmodel.mjs、evaluate-openai-sdk.mjs | 全文静态读；真实供应商验证和 SDK 评估工具，本轮未执行，也不作为核心 API |
| Python pyproject.toml、Dockerfile、examples/generation.py、examples/server.py | 全文；包配置与宿主应用，服务监听/演示 IAM 留在应用侧 |
| Python scripts 下七个 .py | 全文静态读；包含 check-package、五个合同/HTTP runner 及 measure-journal-validation；内部性能脚本依赖私有实现可以，但不是公共包合同 |
| Rust Cargo.toml、Dockerfile、examples 下八个 .rs、scripts/check-package.py | 全文静态读；原生消费者、HTTP 宿主与开发合同 fixtures，均未编译/执行 |
| 三语言 README、native-runtime、architecture 与配置/模型/历史专题 | 当前契约与实现解释阅读；历史验证结果不作为本轮证据 |
| 根 scripts/check-release.py | 全文静态读；版本/schema 发布脚手架，未执行 |
| 根其余合同 runner、全部 test/tests 与历史 change | 本轮仅清单/相关段落或未读，没有声称逐文件全文覆盖；不属于本轮生产 SDK 全文覆盖范围 |

逐语言的完整依赖/接口表与并发校准记录保留在 [TypeScript](/tmp/solaris-ts-static-boundaries-2026-11-02.md)、[Python](/tmp/solaris-python-static-boundaries-2026-11-02.md)、[Rust](/tmp/solaris-rust-static-boundaries-2026-11-02.md)。外部 [另一份架构审查](/Users/lordcasser/workspace/projects/solaris-agent/docs/reviews/sdk-architecture-review-2026-11-02.md)也已阅读用于交叉理解，其测试、探针和下游结论未计为本轮执行成果。

## 整改先后

先定公开合同与概念归属，尤其是 input/binding/canonical 消息和 wire DTO 的区别；随后收拢原输入解析、turn 启动和历史来源读取。已有静态错配保留独立问题记录，不用大规模搬文件掩盖。

然后提取公开接口，移动现有薄句柄与创建装配；HTTP/MCP 进入外围，模型请求实现集中到 `llm/`，以已经组装好的上下文作为调用边界。core 内按 state/execution/context/projection/storage 组织已有代码，由 agent 核心从 timeline 组装上下文、冻结请求并采用调用结果。每步都能解释哪个原所有者被收窄、哪些依赖被消除；只移动目录且依旧传整个 Stored 的改动不算完成。

本轮遵守“先分析代码”，没有执行这些整改，也没有安排或运行新测试。后续是否进入实现，由独立实施范围决定；本报告不能登记为跨语言整改已完成。
