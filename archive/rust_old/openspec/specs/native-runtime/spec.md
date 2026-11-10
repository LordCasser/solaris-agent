# native-runtime Specification

## Purpose

规定 Rust SDK 如何通过 crate、trait、所有权和 Tokio 任务实现共同合同。共同功能与接口由根规格负责：[multilanguage-sdk](../../../../openspec/specs/multilanguage-sdk/spec.md)、[session-service](../../../../openspec/specs/session-service/spec.md)、[generation-channel](../../../../openspec/specs/generation-channel/spec.md)、[workflow-channel](../../../../openspec/specs/workflow-channel/spec.md)、[interactive-channel](../../../../openspec/specs/interactive-channel/spec.md)、[loop-channel](../../../../openspec/specs/loop-channel/spec.md)、[tool-conversations](../../../../openspec/specs/tool-conversations/spec.md)、[conversation-delegation](../../../../openspec/specs/conversation-delegation/spec.md)、[session-configuration](../../../../openspec/specs/session-configuration/spec.md)。本规范不另定义行为版本或跨语言数据卷格式。

## Requirements

### Requirement: 原生 crate 与显式宿主装配

Rust SDK SHALL 以本语言 crate 提供 `AgentServer`、`Session` 和 channel 定义。宿主 SHALL 使用 `ServerOptions` 与普通 trait 实现提供业务 handler、授权和凭据解析，模型协议由 `Protocol` 注入；SDK 不依赖其他语言进程执行工作，也不引入业务客户端注册容器。HTTP 交付不属于 crate 分发面：SDK SHALL 仅保证公开导出足以装配 HTTP 交付，参考实现位于 `examples/http_server/`（非 SDK 合同，使用方可复制修改）。

下游 API SHALL 由 crate root 的显式 re-export 构成；journal、history 投影和 attempt 类型等运行时内部模块 SHALL 保持 crate 内部可见，不通过集成测试路径公开。公共 trait 签名涉及的类型 SHALL 能通过 crate root 导入。

#### Scenario: 应用只使用 SDK
- **WHEN** 应用提供 `Handler`、`Authorizer` 和 `CredentialResolver` 并创建 `AgentServer`
- **THEN** 应用可直接创建 session、提交输入和等待结果；需要 HTTP 交付时复制 `examples/http_server` 参考实现装配，`create_http_router`/`Authenticator` 不由 crate root 导出

#### Scenario: 外部 crate 实现公开扩展 trait
- **WHEN** 下游 crate 实现 `ToolHandler` 并返回一个 `BoundTool`
- **THEN** 所需 trait 与签名类型均可从 crate root 导入，内部 journal/history 模块不可通过 crate API 导入

### Requirement: 共享句柄与资源归属

Rust SDK SHALL 使用可克隆句柄共享服务和 session 状态；跨任务的宿主扩展 SHALL 通过 `Send + Sync` trait 与 `Arc` 共享。每个 session 的 journal、执行资格及 worker/timer 句柄 SHALL 归于同一运行状态，反向引用不形成服务与 session 的强引用环。显式异步关闭负责等待任务退出及关闭资源，不依赖句柄析构完成异步收尾。

#### Scenario: 多个句柄引用同一 session
- **WHEN** 应用克隆 `AgentServer` 或 `Session` 后并发调用
- **THEN** 调用共享原 session 的运行状态和提交边界，不创建第二份 journal 或独立执行循环

### Requirement: Tokio 任务与提交资格

Rust SDK SHALL 在 Tokio 上驱动 session worker、loop timer 和异步扩展；模型与工具并发名额由运行时统一管理。对 session 的接纳、停止、阶段推进和结果采用 SHALL 在同一 session 提交锁内复核相应执行资格；等待授权或网络期间不得持有该锁。停止信号与任务取消只影响本地执行，提交资格还 SHALL 通过 session epoch、当前输入及停止/终态复核，关闭后的观察资格 SHALL 单独失效。

#### Scenario: 授权等待期间执行资格失效
- **WHEN** 已开始的异步调用在 session 停止或关闭后才返回
- **THEN** 调用在恢复提交前复核资格，旧 worker、timer 或 workflow context 不能继续接纳或采用结果；具体停止与恢复行为仍遵循根 session-service

### Requirement: Rust 类型与 JSON 边界

Rust SDK SHALL 以具名 struct、enum 和 trait 表达宿主装配、channel kind、授权结果及流程/工具上下文，语言方法和字段使用 Rust 的 snake_case。配置、HTTP 与持久 JSON 的字段 SHALL 显式遵守共享命名；业务正文及当前开放 JSON 配置/记录可使用 `serde_json::Value`，不能由 Rust 标识符拼写推断共享 JSON 字段名。错误 SHALL 通过本地 `Result<T>` 和 `Error` 传播，再由 HTTP 层映射。

#### Scenario: Rust 字段与外部字段不同
- **WHEN** 应用读取 `ToolContext.deadline_at` 或配置模型输出额度
- **THEN** Rust API 使用本地字段名，JSON 仍使用合同中的 `deadlineAt`、`maxOutputTokens` 等字段；不得将 snake_case 自动当作外部格式

### Requirement: 单个 journal 的同步提交边界

Rust 实现 SHALL 由 session 独占的 crate-private `Journal` 顺序提交 JSONL 批次；写入成功后才更新内存记录与发布对应通知。`Journal` 的实现接口保持同步；异步 runtime SHALL 用 Tokio 阻塞任务承接文件操作，并以同一 session owned guard 保留资格检查、写入及发布的顺序边界。下游不通过 crate API 直接操作 `Journal`；读取、修尾、提交及关闭的失败语义遵循根共享合同。

#### Scenario: 异步执行路径调用同步 journal
- **WHEN** runtime 从 worker、接纳、恢复或关闭调用 journal 文件操作
- **THEN** 文件工作在阻塞线程内执行，其他异步任务不通过同步状态锁等待磁盘；本地 future 被取消不被解释为写入已停止

### Requirement: 模型适配与按需 MCP

Rust SDK SHALL 通过 `Protocol` 隔离模型协议，当前 `ChatCompletions` 使用 reqwest 实现 Chat Completions 流适配；模型重试资格与已持久化请求由 core 管理。MCP SHALL 通过显式 `mcp` Cargo feature 启用 RMCP 客户端和 `define_mcp_tool`，默认 feature 不包含该依赖。绑定后的工具连接 SHALL 由 `BoundTool` 表达独占可变使用及显式关闭，不能将丢弃本地 future 当作远端动作已撤销的证据。

#### Scenario: 默认构建与 MCP 构建
- **WHEN** 应用分别使用默认依赖和 `features = ["mcp"]`
- **THEN** 默认构建不导出 MCP 模块和工厂，启用 feature 的构建通过相同 `Tool` 与 core 执行边界装配 RMCP，不创建另一套运行时

### Requirement: 不可变共享记录快照

Rust 运行时 SHALL 使用标准库共享所有权持有不可变记录快照。获取快照不得深复制全部记录或历史正文；候选提交 SHALL 共享未改变的记录，仅替换本批变更的值，写入成功后才发布新快照。旧快照 SHALL 保持原记录版本，持有快照不代替当前授权、停止及执行资格检查。模型 payload 与对外 JSON 仍按需要从相应记录投影，不引入第二套持久账本。

#### Scenario: 长历史快照后提交状态更新
- **WHEN** session 已有长历史，运行时取得快照后提交一项状态更新
- **THEN** 获取快照仅共享记录表，候选与旧表共享未变正文，旧快照仍观察更新前状态，新的当前表仅在提交成功后可见

#### Scenario: 快照后写入失败或读取失权
- **WHEN** 候选已建立但文件写入失败，或异步授权等待期间读取权失效
- **THEN** 写入失败不发布候选，旧记录不被修改；读取失权拒绝交付已捕获结果，不能借共享快照绕过权限检查

### Requirement: 阻塞文件操作隔离

Rust 运行时 SHALL 将可能等待磁盘的 journal、附件及异步入口的目录文件操作移出 Tokio 异步执行线程。session SHALL 使用异步锁等待串行状态所有权，获得资格的阻塞任务 SHALL 持有 owned guard，顺序完成写入与内存发布；关闭 SHALL 等待先取得所有权的存储操作完成。公开文件工具 `hash_artifacts` SHALL 明确同步性质；journal 与 session 目录枚举保持内部可见。

#### Scenario: 慢磁盘与并发 session
- **WHEN** 一个 session 的重放或文件提交被阻塞，另一个 session 有可执行工作
- **THEN** 其他 session 的公开 open 和异步定时任务仍可推进，全局 registry 不跨磁盘等待持锁，同一 session 不发生批次重排，尚未成功的提交不发布

#### Scenario: 等待写入时关闭
- **WHEN** 阻塞操作已取得 session guard，但原 await 被取消或宿主关闭 session
- **THEN** 原阻塞任务仍顺序完成此次写入及至多一次发布，关闭等待该所有权释放后使旧调用失效；尚未取得所有权的旧调用在新锁等待后重新检查资格，不得采用迟到结果

#### Scenario: 部分写入失败
- **WHEN** journal 的实际 append 在写入前缀后失败
- **THEN** 候选 records 与 seq 不发布、session fault；重新打开只采用完整前缀，显式 repair 后才允许继续写入

### Requirement: Rust 会话配置入口

Rust SHALL 通过 `Session::configuration()` 和 `Session::configure(values, branch_id)` 实现根 [session-configuration](../../../../openspec/specs/session-configuration/spec.md) 合同。配置默认值、每 input 固定值和 Timeline rewind 快照 SHALL 沿现有 `Records` 与同步 Journal 提交边界保存；configuration API SHALL 不启动 worker。服务装配只验证声明与 provider 选择，不读取 skills 文件；创建新 session 时冻结其 skills 目录，已有 session 的恢复 SHALL 只使用 Journal 快照。

#### Scenario: 更新后已有 input 与新 input 并存
- **WHEN** interactive 队列中已有冻结 input，随后更新默认值并接纳新 input
- **THEN** 旧 input 与其请求保持旧选择，新 input 固定新选择；冷恢复按请求所属 input 校验冻结模型和预算。

### Requirement: 模型 attempt 的单一工作类型

Rust 运行时 SHALL 以具名 struct 表达模型 attempt 的必需字段，以 enum 表达结果与带完整错误字段（可选 details）的失败，未终结 SHALL 保留结果未知。采样、重试、usage 更新和摘要额度读取 SHALL 使用该工作类型，在通用 JSON journal 边界转换，不保留平行 typed cache 或第二账本。serde SHALL 保留现有扁平字段、未知扩展及计量缺失语义；开放业务正文仍可使用 JSON。

#### Scenario: 已保存 attempt 重放
- **WHEN** 运行时读取既有合法 JSONL 的登记、部分 usage 或终态 attempt
- **THEN** 还原原 requestRef、number、recordedAt、usage 和终态；缺失计量不变成零或 null，未知扩展仍可在更新后保留

#### Scenario: 类型化状态推进
- **WHEN** 模型调用报告累计 usage 或从已登记状态进入结果或失败
- **THEN** 同一 attempt 的工作类型承载更新，累计值覆盖原键，Result 与带 code/retryable/retryAt 的 Error 互斥，提交仍经过原资格及 journal 发布边界

#### Scenario: 损坏 attempt 被拒绝
- **WHEN** attempt 缺少必需字段、字段类型或 outcome 非法、失败缺少错误字段、非失败状态带有错误专属字段，或记录 key 与 requestRef/number 不一致
- **THEN** 提交及重放拒绝该记录为 corrupt-session，不发布坏候选；optional flattened enum 的解析失败不得被当成未终结，扩展字段不得覆盖 typed 错误字段

### Requirement: 调查的本机结束工具与引用候选

Rust SHALL 通过具名配置的 `end` JSON Schema 和 crate root 的 `WorkflowContext::investigate` 实现共同 [workflow-channel](../../../../openspec/specs/workflow-channel/spec.md) 的调查完成合同。内建工具 SHALL 进入原执行、参数校验、证据、配对及恢复路径；实际模型工具和 system 完成义务随 session 定义冻结。调查终态 SHALL 只关联原成功 callRef，公开候选通过同一证据投影，父 handler 通过原 `save`/`finish` 资格边界采用。

#### Scenario: 证据后中断再恢复
- **WHEN** end 证据、配对或调查终态已提交，父 handler 尚未完成阶段采用
- **THEN** 显式恢复复用原调用与 schema，不重复采样候选；取消或当前权限否定仍先行生效，权限未知维持可恢复阻塞

#### Scenario: 普通文本遗漏 end 的原子纠正
- **WHEN** workflow/loop 调查的原请求保存正常停止且无工具调用的结果
- **THEN** 同一 session 提交锁内复核原 turn、request.result、执行资格和子期限，并原子保存非空 assistant 正文、固定 system 反馈及已消费 request 位置；不增加输入、授权或工具回执，后续沿原循环额度执行

#### Scenario: 纠正提交边界恢复
- **WHEN** 进程停在原结果已保存、纠正已提交或下一请求已冻结的位置
- **THEN** 显式恢复复用原结果和冻结历史，反馈只写一次，原证据不重执行；取消、关闭、撤权和期限仍先行，授权等待跨过子期限时优先按 deadline 收尾，其余授权未知维持 blocked；已成功调查不因子期限后来到达而被推翻

### Requirement: 有界的公开工具事实读取

Rust SHALL 从原 call 记录通过 `Session::tool_facts` 和 `read_tool_value` 公开共同 [tool-conversations](../../../../openspec/specs/tool-conversations/spec.md) 的工具事实。`ToolFactsOptions` 与 `ToolValueField` SHALL 从 crate root 导出；WorkflowContext SHALL 隐式绑定当前 request 并委托相同读取实现。结果沿现有公开读取接口采用 `serde_json::Value`，不公开 journal/history 模块。

interactive 查询 SHALL 支持原输入所属 child，以 child 自身 conversation、turn 和 submission 归属筛选，不要求 child turnId 与主输入 turnId 相同。所有 facts item SHALL 带来源记录的真实 `conversationId`；workflow/loop item SHALL 另外带 `investigationRef`。facts/value 交付 SHALL 在授权等待后再次检查 session 未删除或关闭，旧句柄不得读取已删除 session 的事实。

records 与默认提交序号 SHALL 在同一异步状态锁内捕获，分页 SHALL 仅包含边界内已配对的调用，按终结提交位置/调用身份稳定排序。整个 page 的 JSON UTF-8 字节和项数 SHALL 有界，参数与证据超过内联/页预算时 SHALL 返回原值引用，分片读取 SHALL 绑定调查、submission、调用、字段与可选固定提交位置。每次交付 SHALL 复查当前来源和实际工具参数的 read 权限，不调用执行资格检查、模型、工具或 resume，也不维护第二账本。

#### Scenario: 终态重启只读大值
- **WHEN** 外部 crate 重开终态 session 并持有原调查和大值引用
- **THEN** 当前获准读取者可分页还原原 JSON 和 hash；失权或越调查引用被拒绝，读取不会创建模型或工具工作

#### Scenario: interactive child facts 使用 child 自身范围
- **WHEN** 原输入所属 child 已完成工具调用，调用方以 requestId 和 conversationId 查询事实或读取参数/证据
- **THEN** 正常返回 child 的事实，item 带 child 的真实 conversationId；跨输入、turn 或无关 child 仍拒绝

#### Scenario: 删除后授权等待返回的旧事实句柄
- **WHEN** facts/value 读取在当前 read 授权期间暂停，session 被删除并以同 ID 重建
- **THEN** 旧读取不得返回旧值或新对象内容；旧句柄继续拒绝，重建对象保持自己的 Journal 状态

### Requirement: 不可变 timeline 与 Rust 控制参数

Rust SHALL 使用现有 `Records`、Tokio 状态锁与 `StateGuard::blocking` 承接根 [timeline-branches](../../../../openspec/specs/timeline-branches/spec.md) 合同。公开参数 SHALL 从 crate root 导出，interactive/workflow 的新接纳与取消 SHALL 显式携带 branch；HTTP 与 SDK 委托相同提交入口，不增加平行 actor。

#### Scenario: 阻塞 rewind 等待者被丢弃
- **WHEN** rewind 已取得 owned guard 并进入阻塞写入，而调用方 future 被丢弃
- **THEN** guard 继续持有事务直至完整写入及发布完成，关闭等待相同所有权，原操作重试读取同一持久回执

### Requirement: Arc 分块历史索引

Rust SHALL 从日志派生共享不可变分块序列和稀疏引用，按 head/history/conversation 的固定版本投影。追加 SHALL 仅复制必要的索引路径及末叶引用，不复制全部正文或历史 Vec；分叉 SHALL 共享目标前缀。索引 SHALL 随候选在提交成功后发布，不持久化另一份索引文件或 typed 业务账本。冷重建 SHALL 校验原始来源、安全点闭合和不可变记录。

#### Scenario: 共享末叶后追加与摘要采用
- **WHEN** 两条分支共享消息 root，其中一条追加消息或采用新摘要/notes
- **THEN** 旧 Arc 快照、冻结请求和安全点保持各自原版本；消息相同不使采用状态串到另一版本

#### Scenario: 写入失败与缺失原始引用
- **WHEN** 候选已经派生索引但 append 失败，或重放缺少 history-base 来源、前驱或父级收尾证明
- **THEN** 失败候选不发布，损坏日志返回 corrupt-session，不能依赖摘要或索引构造空历史继续

### Requirement: Rust Journal 写集与完整重放等价

Rust Journal SHALL 在已完整验证的前缀上按写集应用原逐记录规则，并保留旧引用可能失效时的完整验证。不可变记录、冻结 payload/result、配对、安全点父子关系、history-base 与 compaction 来源不得因未写入旧 key 而跳过。init 和当前 branch/head 约束 SHALL 每批检查。冷 open 与 repair SHALL 对每个完整批次及最终状态运行完整 validator，不能只检查尾行。

#### Scenario: 原输入正文影响旧压缩请求
- **WHEN** 本批改写旧 input 正文，或新增 input 复用旧 turn 并覆盖来源索引
- **THEN** 本批完整校验旧压缩请求的来源，拒绝与保存历史不一致的正文

#### Scenario: 不相关记录不复制 timeline root 表
- **WHEN** 本批只更新 state、attempt 或 request
- **THEN** 新旧候选共享原 timeline 索引 Arc；记录表的未变正文共享，旧快照不变

#### Scenario: 写入所有者的 future 被丢弃
- **WHEN** 阻塞提交已取得 owned guard，调用方 future 被丢弃且 close 等待
- **THEN** 提交继续按原顺序完成至多一次发布，close 等待 guard 释放；完整行丢回执后冷重建得到同一结果，失败仍不发布候选

### Requirement: Rust Journal 响应正文编码可逆

Rust SHALL 在 Journal 层把逻辑 Records 与物理 JSONL 编码分开。模型响应正文以 session artifact 保存 canonical blocks，request 仅保留带长度和 SHA-256 的 descriptor；纯工具空正文保持内联且不新建 artifact。Journal 编码 SHALL 仅对明确定义的 request result、assistant history message、interactive conversation/input terminal，以及 `timeline-node.conversation`、`safe-point.conversation/input` 形状省略正文，不做任意递归替换。冷重放 SHALL 先验证 descriptor 路径、完整性和 responseRef 指向，再补齐逻辑正文并执行现有逐批完整 validator。responseRef 必须归属于精确原 request/turn/input/conversation；引用和内联正文并存、引用缺失、越权归属或 artifact 缺失/损坏均按 corrupt-session 拒绝。公共 history/model payload 投影 SHALL 移除内部 responseRef。

#### Scenario: 近单批上限响应与冷重放
- **WHEN** 符合模型输出字节与 wire 限制的大响应同时进入 request、assistant history、interactive terminal 和 timeline snapshots
- **THEN** 物理批次只存一次 canonical blocks 与正文引用，冷读恢复原文，公开响应/历史/后续请求保持一致

#### Scenario: 响应 artifact 写入失败
- **WHEN** 模型响应已返回但正文 artifact 无法写入，Journal 仍可保存尝试状态
- **THEN** 不提交成功结果，写入非重试的 storage-failed 结果，resume 不再次采样

#### Scenario: 恶意或互相矛盾的磁盘引用
- **WHEN** response artifact ref 不符合 session 文件名约束，或物理行同时包含 responseRef 与正文副本
- **THEN** 不读取任意路径或静默覆盖正文，冷打开返回 corrupt-session

### Requirement: Rust 节点派生路径与资源身份固定

Rust 已提交 timeline node 的 path/resources SHALL 保留首次提交时的派生引用。重复同值 node SHALL 复用原 root，不重新采样当前父路径或 call；不同值仍 SHALL 由原不可变记录规则拒绝。候选准备、成功发布与逐批独立冷重建 SHALL 采用同一规则，遵守根 [timeline 冻结合同](../../../../openspec/specs/timeline-branches/spec.md)。

#### Scenario: 同值旧 node 伴随当前 call 变化
- **WHEN** 内部批次重复写入旧 node 的相同 JSON，并修改原校验允许变更的未终结 call
- **THEN** 原 head 和后继 head 继承的资源授权引用保持首次提交时的工具参数；旧 Arc 快照和独立冷重建得到相同引用，不让主事实表的后续值重绑定旧 head

#### Scenario: 非法旧 node 或 append 失败
- **WHEN** 批次改写旧 node 的 JSON，或合法候选的文件追加失败
- **THEN** 旧路径、资源引用和已发布序号保持原值，不发布候选状态

### Requirement: Rust 已采用 compaction 固定摘要身份

Rust SHALL 固定 compaction 首次保存的完整 JSON。未采用记录只 SHALL 允许原样补入首次 string replacement；已采用记录只 SHALL 允许同值重复。首次采用不得夹带 source、summary、historyId、范围、previous 或其他字段变化，采用后不得改变或删除字段。完整校验、写集校验和逐批冷重建 SHALL 采用同一约束，使旧 request 保持原 payload。

#### Scenario: 旧 compaction 更换合法 summary
- **WHEN** 内部批次把既有已采用 compaction 的 summary 引用从 S1 改为另一合法 S2
- **THEN** 拒绝该重绑定，旧请求、旧 Arc 快照和独立冷重建仍得到 S1 的原 payload

#### Scenario: 保存候选后恢复首次采用
- **WHEN** 原 span 已保存且 replacement 缺省，summary.result 保存后进程重开，再提交原 span 补首次 replacement
- **THEN** 正常采用原候选并保持所有保存字段不变；同值重试允许，夹带字段变动或采用后回退拒绝

#### Scenario: 非法中间提交后恢复原值
- **WHEN** 日志中间完整批次更换已采用 span 的字段，后续批次写回原值
- **THEN** open 与 repair 按中间批次拒绝损坏，不只验证最终值

### Requirement: Rust 持久 turn 输入身份唯一

Rust SHALL 固定已绑定 turn 的 input.turnId、requestId 与 submissionId；一个 turn 不得由不同输入身份持有。候选及 previous 的来源查找 SHALL 与这些持久身份一致，完整校验、写集校验与逐批冷重建 SHALL 采用相同规则。合法首次 turn 绑定和 parsed/状态/终态更新仍 SHALL 沿原记录流程保存，不新增来源账本。

#### Scenario: 同正文 input alias
- **WHEN** 内部批次新增同正文但 requestId/submissionId 不同的 input，并复用旧 turn，或同批多个新 input 共用新 turn
- **THEN** 拒绝该批，不改变旧冻结摘要来源、旧 Arc 快照和原持久记录；冷重放按每个完整批次拒绝冲突

#### Scenario: 排队输入首次纳入与终态更新
- **WHEN** 未绑定 turn 的合法输入首次纳入 turn，或原输入保存 parsed、状态与终态且身份不变
- **THEN** 正常提交，后续冻结读取仍保留原 requestId/submissionId

### Requirement: Rust 单 provider 目录与冻结目录 key

Rust SHALL 用 ServerOptions.providers 装配唯一 provider 目录，角色 model 以完整字符串表达，并按首个斜线精确查找。请求 SHALL 保存原 selected key，协议 provider/payload/secret 的 payload.model 使用锁定 wire 映射；授权 SHALL 使用原完整 key。恢复 SHALL 沿现有完整配置和 implementation 身份核对，不新增兼容目录或当前目录反向推断。

#### Scenario: 共享 wire 的多个目录项
- **WHEN** 不同 provider 或同一 provider 的多个目录项发送相同 wire 名
- **THEN** 请求、授权和后续统计保持各自保存的完整 key，含额外斜线的 model id 不截断

#### Scenario: 同 key 更改 wire 配置
- **WHEN** 重开服务改变相同 key 的 wire 映射或 provider 配置
- **THEN** 原请求恢复按配置不匹配阻塞，获准只读仍保留原身份，不重新选择模型

### Requirement: Rust 原 Attempt 的逐字段确认与统计快照

Rust SHALL 复用 Attempt 保存 final_fields，按安全整数原子合并每个计量事件；已有最终确认不得降级或改值。请求出生的 selected key、purpose、owner 与 summaryFor SHALL 保持原归属。完整/写集/cold 采用相同持久约束，不保存累计统计账本。

#### Scenario: 临时缓存观测与最终总量
- **WHEN** input/output 最终确认而旧 cacheRead 仍临时，或非法分项确认到达
- **THEN** 原子保存合法字段，非法事件保持旧值；总量与缓存样本按根合同各自计算

### Requirement: Rust 完整 Records 的基础统计读取

Session::usage SHALL 固定完整物理 Records/seq，再在锁外执行当前基础 read 授权及交付复核，覆盖所有分支和 loop 轮。调查 SHALL 绑定原 requestId 与 workflow/loop 的实际根调查 ref；投影沿冻结 parent key/turnId 纳入监督后代，不暴露 child 别名或 interactive 调查入口。ask SHALL 使用目标 configurationKey、发送方原 conversation/submission 归属，interactive 输入范围包含所属 child。分组排序、null/zero、checked_add 溢出及 HTTP 错误遵守根 usage 合同。

#### Scenario: 授权等待期间新计量提交
- **WHEN** 查询已经捕获原 Arc 快照，等待授权期间当前 attempt 继续提交
- **THEN** 本响应保持原记录与 commitSeq，下一次可见新值；失权或关闭仍拒绝交付

#### Scenario: 仅模型或正文来源不可用
- **WHEN** 当前主体基础读取权成立而旧目录、实现、凭证或正文来源不可用
- **THEN** SDK 可打开句柄并读取数字；正文接口继续独立核对其来源，不为数字查询恢复业务


### Requirement: Tokio 父子 conversation 的原提交边界

Rust SHALL 以同一 session 的 conversation、ToolCall、request 和 journal 实现根 [conversation-delegation](../../../../openspec/specs/conversation-delegation/spec.md)，由 Tokio 子任务执行子 conversation。子任务的提交资格 SHALL 通过 task-local conversation 身份、原 session epoch、所属 submission、父 turn 与祖先终态共同复核；本地 watch 取消只作用于目标子树，不能把子项失败写成整个输入停止。父级完成 SHALL 等待子任务清理。

#### Scenario: 父级完成等待子任务清理
- **WHEN** 父 conversation 结束当前 turn 时，其 child task 正在执行，或 child 的外部调用结果迟到
- **THEN** 父级等待子任务完成清理；原 session epoch、submission、父 turn 和祖先状态阻止迟到结果提交，局部取消不会终止其他 conversation

### Requirement: Rust conversation 工具选择与配置身份

`ServerOptions::registered_tools` SHALL 是全局用户工具注册入口，MCP adapter SHALL 继续将工具转换为同一 `Tool` 注册形式。channel `tools` SHALL 保持工具名称上限；configuration.tools 省略时 conversation 继承 channel 上限，显式列表与上限求交，空列表禁用用户工具。直接 `WorkflowContext::request` SHALL 始终不提供工具。

conversation、冻结 request owner 和 `ToolContext` SHALL 使用 `configurationKey` 标识具名配置；ToolContext SHALL 同时暴露 `generation`、`parent_conversation_id`。子项用户工具 SHALL 由 channel 上限、target 配置、原输入选择和当前授权确定，不与父 conversation 当前工具列表求交。材料来源 SHALL 使用原 callRef 和参数复核当前 read 授权，不要求来源工具名位于接收方 conversation 的可执行工具集合。

`conversation_create`、`conversation_observe`、`conversation_cancel` 与 `conversation_message` SHALL 作为 SDK intrinsic ToolCall 进入原配对、当前授权与恢复路径，不借用宿主 ToolHandler 或外部工具许可。`observe(wait=true)` SHALL 先订阅 commit 通知再读状态；挂起的是原调用 future，不登记模型 attempt、新 turn 或轮询请求。

Rust `observe` 的显式 `conversationIds` SHALL 只接受同一 owner submission 和同一当前有效根 conversation turn 下的目标；省略时仍选择直接 child。cancel 继续限制为直接 child。等待环 SHALL 从原 Records 派生：活动 parent 到未终结 child 的隐式收尾边，以及已派发、仍阻塞且处于活动 batch 的 observe wait 边。候选目标可达 caller 时返回普通 ToolCall 失败 `wait-deadlock`/400，details 为 `{constraint:"wait-cycle",conversationId,targetConversationId}`，不停止目标。只有实际挂起时才在图检查的同一 state 临界区为原 call 首次提交 `attempts=1` 与 `startedAt`；恢复不重复增加。任一目标终结或 caller 收到消息后不保留等待边；通知 lagged 时重新读取提交快照。create receipt SHALL 带 `{wait:{conversationIds:[conversationId],wait:true}}`，并由可用 observe 的 conversation 得到原 ID 等待指引。

#### Scenario: 配置选择、出生工具上限与来源授权
- **WHEN** interactive conversation 的配置省略 `tools`，输入选择一个配置工具，父 conversation 创建一个具有不同 target 工具配置的 child，并将父级材料发送给 child
- **THEN** conversation 只获得 channel 上限与输入选择的交集；child 的工具按 target 配置、同一输入选择和当前授权独立计算，不受父级当前工具列表限制；材料按原 callRef 与参数复核当前 read 权限，即使来源工具名不在 child 工具列表中也可提供
- **AND** 直接 `WorkflowContext::request` 的冻结请求不携带工具；`ToolContext` 标识配置、generation 和 parent conversation

#### Scenario: 等待父级与正在运行的子项通信
- **WHEN** 模型和外部工具并发名额均为 1，父级挂起 observe，子项通过 ask/send 协调
- **THEN** 等待不占并发名额，ask 使用独立冻结无工具请求，send 的原回执与收件事实同提交保存；接收者只在闭合边界消费，主消息投影保留 senderConversationId，模型消息保留正文来源标记

#### Scenario: 同树显式等待和等待环
- **WHEN** conversation 显式等待同树兄弟或 ancestor，已有活动等待路径可从目标回到 caller
- **THEN** 正常 sibling wait 可挂起并由消息/终态唤醒；成环候选返回 wait-deadlock 和 wait-cycle 详情，不创建第二个等待实体、不停止目标；自等与隐式 parent-child 收尾边同样参与检测

#### Scenario: 子任务中断与当前权限复核
- **WHEN** 子任务被取消、父级停止、运行时关闭或收到迟到外部结果
- **THEN** 原同锁资格阻止迟到采用，局部 ToolContext watch 传播子树停止，其他子项可继续；恢复复用闭合调用及原未完成创建、消息、问答和观察，ask 固定 sourceCommit 与原调用来源引用并递归复查出生工具上限和当前读取权

#### Scenario: 限深与投影隔离
- **WHEN** 子项达到 channel 的 maxGeneration 或模型伪造更深的 create 调用
- **THEN** 工具 schema 与提示不暴露 create，实际派发仍独立拒绝；子项模型流及历史不写入 interactive 主消息或 partial，usage 通过原 submission 汇总，并将 ask 请求保留为独立 purpose

### Requirement: Rust 结构化服务错误沿原事实传播

Rust `Error` SHALL 提供可选 `details: Option<Value>` 与 `with_details` builder；SDK 构造的 details SHALL 为对象，只含公开约束和定位字段。HTTP 错误响应、`Session::watch`/SSE 最终 input.error、`Submission::wait` 与 `Session::find_input` SHALL 投影相同 code、message 和可选 details。已接纳错误 details SHALL 写入原 input stop/terminal，工具错误 SHALL 写入原 ToolCall 并通过 ToolFact 顶层 details 和模型错误回执投影；不增加独立账本。已提交的 input stop/terminal、request stop 与已终结 attempt/ToolCall 上的 details SHALL 随原事实不可变：已有 details 不得修改或删除，原本没有 details 时不得在后续提交补加。

#### Scenario: 可选 details 的已接纳错误冷读
- **WHEN** 模型调用在 input 已接纳后返回带 details 的错误，并关闭后重新打开 session
- **THEN** SDK wait、SSE result input、HTTP input 查询与冷读均保留相同 code、message、details；无 details 的错误仍省略该字段

#### Scenario: 子项材料读取拒绝局部失败
- **WHEN** target 模型当前 read 权限拒绝某一来源工具
- **THEN** 原 conversation_create ToolCall 记录 conversation-forbidden 及 material-read details，模型错误回执和 ToolFact 保留该 details，child 不创建且父级可继续执行

#### Scenario: 取消和失败写入竞争
- **WHEN** 已提交取消后迟到的带 details 错误返回，或包含 details 的 stop 批次写入失败
- **THEN** 既有 stop/terminal 不被覆盖；写入失败不发布 details，冷重放只恢复成功提交的事实

#### Scenario: 已提交错误细节不可改写
- **WHEN** 后续 journal 批次修改或删除已保存 input、request、attempt 或闭合 ToolCall 的 details，或为原本无 details 的终态补加 details
- **THEN** 提交和冷重放拒绝该记录为 corrupt-session

### Requirement: Rust 数据卷操作系统级独占所有权

`AgentServer::create` SHALL canonicalize 数据目录并在任何可写 Journal 打开、创建或修尾前，以标准库文件锁取得覆盖服务生命周期的非阻塞独占 owner。锁 SHALL 留在独立的卷锁文件上且不 unlink；OS 锁竞争 SHALL 返回 `volume-already-open`/409 和 `{constraint:"storage-owner"}`，其他锁文件 I/O 错误保留 `storage-failed`。同进程 `VOLUMES` 集合可作为快速拒绝检查，但不能替代 OS 锁。服务关闭 SHALL 拒绝新存储打开、等待已开始的受控 Journal 操作结束、关闭全部 session Journal 后释放 owner；即使某 Journal close 出错也继续清理。该合同仅针对本机 OS 文件锁，不承诺跨主机或分布式一致性。

#### Scenario: 多进程卷竞争与别名
- **WHEN** 一个进程持有数据卷 owner，另一个进程通过相同或规范化后相同的符号链接路径尝试创建服务
- **THEN** 后者在打开或修复业务 Journal 前得到稳定冲突错误，卷内已有业务文件保持不变；独立目录仍可并行取得 owner

#### Scenario: 正常关闭与进程终止
- **WHEN** owner 正常关闭，或持锁进程被操作系统终止
- **THEN** 所有受控 Journal 收尾后或 OS 回收 fd 后，下一服务可取得锁并经显式 Session resume 或 AgentServer recover 恢复原事实

### Requirement: Rust recover 保留枚举时的对象身份

`AgentServer::recover` SHALL 在 `storage_gate` 读锁内完成目录快照及对应 `Stored` 对象加载，再释放该锁执行恢复和授权。每个 `Stored` SHALL 在修复 Journal 尾部前、持有其状态锁时确认未删除且已有有效 `init`；缺少 init 的孤立目录跳过，不创建 Journal。快照对象在授权等待期间被删除后 SHALL 跳过；不得按原 ID 重新加载同 ID 新建的对象。完整记录损坏和真实存储错误继续返回错误。

#### Scenario: 恢复授权期间删除并重建
- **WHEN** recover 已加载多个 session，首个 session 的执行授权等待期间，后续 session 被删除并以相同 ID 重建
- **THEN** recover 跳过旧 Stored，新对象保持未受旧恢复写入；已删除目录没有被重建，后续 cold recover 正常完成

#### Scenario: 未初始化目录
- **WHEN** 恢复快照包含没有 `init` 的 session 目录
- **THEN** 不修尾、不创建空 Journal、不调度该目录，其他 session 继续恢复

### Requirement: Rust session metadata 与静止删除入口

Rust SHALL 通过 `AgentServer::create_session(channel, id, owner, metadata: Option<Value>)` 以 crate-native 参数承载可选 metadata；首次 `init` 和 metadata 必须同一 Journal 提交。`Session::view` 与 `AgentServer::list_sessions` 从 init 投影 metadata。服务 SHALL 通过 `AgentServer::delete_session(channel, id, owner)` 承接共享 session-service 删除边界。获准且静止的 session 删除 SHALL 在同一个 lifecycle task 中持有 `storage_gate`；session guard SHALL 将工作检查、rename、旧 Runtime/Journal 失效及 cache 淘汰串行化，task 随后清理 rename 路径。调用方 future 取消不得中止已接受操作，服务 close 必须等 task 结束后才释放卷 owner。旧 Runtime 的 `deleted` 身份与普通 `Session::close` 区分，避免拒绝删除已关闭但仍存在的静止 session。

#### Scenario: 创建重试与冷读取
- **WHEN** session 首次创建提交了 metadata，随后以另一 metadata 重试并冷重开
- **THEN** 只有首次持久值通过授权 view/list 返回，省略时不生成字段，重复业务 ID 不影响 session 身份

#### Scenario: 删除任务与服务关闭
- **WHEN** session 已 rename 且临时目录清理尚未结束，调用方 future 被取消并发起服务 close
- **THEN** 删除继续持有 `storage_gate` 完成 registry 淘汰和清理，close 等待受控 I/O；显式同 ID create 只能在旧删除释放 gate 后创建新 Stored

#### Scenario: 迟到授权的旧对象操作
- **WHEN** delete 或 submit 的授权等待跨过旧 session 删除与同 ID 重建
- **THEN** delete 按当前 registry 中的 Arc 身份拒绝淘汰新对象，submit 在旧 Runtime 的执行资格检查失败，不能向新 Journal 写入

### Requirement: Rust session 按 channel 绑定实现并显式 rebind

Rust `ServerOptions` SHALL 以 `implementation_hashes` 按 channel 名称提供实现标识。创建时冻结对应 channel 的初始配置和 hash；后续 input 固定 `bindingId`，旧 input 缺少该字段时解析为 `initial`。rebind 追加绑定快照并更新当前 binding 指针，不改写 init、旧 input、冻结 request 或来源事实。历史配置按 input binding 读取，child 配置按其 `ownerSubmissionId` 对应 input binding 读取；安全点保存 binding，rewind 恢复该 binding 和默认配置。HTTP 路由由共享 session-service 规格定义，Rust `Session::rebind(RebindOptions)` 使用同一提交边界。视图兼容性检查只使用当前静态 channel、provider、tool 注册，不重新读取 skills 或调用凭据、MCP 与宿主 callback。

#### Scenario: 输入授权等待期间 rebind
- **WHEN** input 正在等待旧 binding 的执行授权，且 rebind 先提交
- **THEN** input 重新按当前 binding 检查执行权限，并在提交时固定新的 `bindingId`；新配置授权失败时不接纳 input

#### Scenario: 历史 input 与 rewind 跨越 rebind
- **WHEN** session 已 rebind 后读取旧 input，或 rewind 到旧 binding 的安全点
- **THEN** 历史 input 按原 binding 读取，rewind 恢复安全点所保存的 binding；冷打开重放得到同一绑定关系

#### Scenario: rebind 的能力和忙碌边界
- **WHEN** generation、workflow 或 loop 请求 rebind，或 interactive 存在在途/排队工作
- **THEN** 前者返回 `unsupported-capability`，后者返回 `session-busy`；不会改写或迁移现有工作

### Requirement: Rust session 活动从原 Journal 派生

Rust SHALL 通过 `Session::activity` 和 `Session::watch_scope` 从同一已提交 Journal 快照投影 session/conversation 活动；观察 SHALL 复用已有通知与读取授权，不保存第二份活动账本。session 观察首发 snapshot，再对提交发 activity；conversation scope 只收窄投影，request 与 conversation scope 互斥。工具变更 SHALL 产生不含参数和结果的摘要事件，包含 sessionId、commitSeq、conversationId、turnId、callRef、工具名、状态、可用时间及 SHA-256 原始参数摘要；缺失持久时间或原始参数时投影 null。当前 timeline branch 外的输入和会话不出现在活动投影。工具 facts/read SHALL 支持 interactive 的 requestId+conversationId，并保留 workflow 的 requestId+investigationRef；工具值仍按 input 原 binding 和当前 read 授权交付。稳定 workflow 进度继续通过 `find_input(request_id).progress` 读取。

#### Scenario: conversation 父子活动与工具摘要
- **WHEN** interactive session 有真实父子 conversation 和已登记工具调用
- **THEN** 活动投影保留父子 ID 及当前状态但不公开内部 role；工具事件包含身份与参数摘要，不含参数、结果或私有执行数据

#### Scenario: 运行中调用与冷开未知结果
- **WHEN** 当前进程仍持有工具调用执行资格，或 session 冷打开后原调用无已提交结果
- **THEN** 前者显示 running，后者显示 unknown；未派发调用显示 not-executed，不能将冷进程的调用继续报告为运行中

#### Scenario: interactive 历史工具值读取
- **WHEN** 调用方以原 requestId 和 conversationId 读取工具事实或参数/结果值
- **THEN** 选择固定原 input、turn 和提交位置，复查原 binding 的当前 read 权限；撤权拒绝读取，观察和读取都不恢复或重新执行工作

### Requirement: Rust Chat Completions 保留 reasoning blocks

Rust `ChatCompletions` SHALL 只将真实 `reasoning_content` 与普通 `content` 映射为有序 `text`/`reasoning` blocks；同一 delta 按 text 后 reasoning 的顺序处理，相邻同类型块合并。自定义 text-only `Protocol` 以 text block 表达，不能合成 reasoning。`request.result`、assistant history、input partial 与公开 history SHALL 保留 blocks，而业务 `text`/`content` 只含普通正文；Chat Completions 历史回送 SHALL 将 reasoning blocks 合并回 `assistant.reasoning_content`。当前每个 block 只保留 `type` 和 `text`，不保存 provider signature 或 opaque 字段。preview SHALL 按 requestRef/attempt 仅保存在内存，在失败、重试、取消或 close 后清除；session activity snapshot 可含当前 `partials`，session SSE delta 需携带 session/conversation/turn 身份、requestRef、attempt、kind、blockIndex、sequence，direct request 使用 null conversation/turn。`Session::response` 和 HTTP `GET /channels/:channel/sessions/:sessionId/responses/:requestRef` SHALL 投影原已接纳 `request.result`，冷读与 history 使用同一 blocks；读取使用原 input binding/source 和当前 read 权限，不受 current branch 投影限制。requestRef 定位前 SHALL 先通过基础 session read 授权；基础 read 被拒时，已知和未知 requestRef 的 response/context 都拒绝为 403，不暴露其存在性。core 对所有输出 text/reasoning blocks 合计限制为 1 MiB；Chat Completions wire 响应另有 512 KiB 上限。工具传入模型的 `maxModelOutputBytes` 不限制模型输出。失败接纳不公开部分 history。

#### Scenario: Chat Completions 混合 reasoning 内容
- **WHEN** Chat Completions delta 同时带 `content` 与 `reasoning_content`，或跨 frame 交错到达
- **THEN** adapter 按实际顺序输出有类型 blocks，相邻同类型片段合并，`text` 只含正文，并只回送已保存的 reasoning block

#### Scenario: attempt 预览失败或重试
- **WHEN** attempt 已发出 text/reasoning delta 后失败、重试、取消或 session close
- **THEN** 对应 requestRef/attempt 的 ephemeral partial 被清除，不拼入新 attempt、accepted response 或历史

#### Scenario: 按 requestRef 冷读 response
- **WHEN** 完整结果已接纳，调用方在恢复后或 rewind 后读取原 requestRef
- **THEN** API 返回原 model/text/stop/blocks 和读时 commitSeq，经原 input binding/source 的当前 read 权限校验，不调用旧模型实现

### Requirement: Rust 暴露冻结 request 的 context 预算

Rust SHALL 通过 `Session::context(request_ref)` 和 HTTP `GET /channels/:channel/sessions/:sessionId/context?requestRef=...` 读取已冻结请求的 `{sessionId, requestRef, commitSeq, model, contextTokens, estimatedInputTokens, reservedOutputTokens, headroomTokens, remainingInputTokens}`。投影 SHALL 使用 request 保存的 input 估值、payload 输出预留、原 input binding 的模型窗口和 headroom；未配置值为 null，任一预算项未知时余量为 null，否则余量为各预算项相减并截断到零。读取 SHALL 使用 response 相同的 request/input/branch 定位及当前 read/source 授权，不要求 result 已产生，不调用模型、MCP、skills、compaction，不累计 usage，也不写 Journal。HTTP query 必须恰有一个非空 `requestRef`，否则返回 `invalid-context-scope`/400；未知请求返回 `request-not-found`/404。

#### Scenario: 冻结后且模型仍运行时读取预算
- **WHEN** request 已提交但尚无完整 result，调用方读取其 requestRef
- **THEN** 返回原冻结请求预算；读取不等待模型完成，也不改变 request 或 session 状态

#### Scenario: 旧分支请求与授权
- **WHEN** request 所属 input 在 rebind 或 rewind 前冻结，且调用方仍获准读取原 input/source
- **THEN** 返回原 request 的绑定模型和保存估值；当前授权拒绝时不返回预算内容
