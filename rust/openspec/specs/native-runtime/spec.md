# native-runtime Specification

## Purpose

规定 Rust SDK 如何通过 crate、trait、所有权和 Tokio 任务实现共同合同。共同功能与接口由根规格负责：[multilanguage-sdk](../../../../openspec/specs/multilanguage-sdk/spec.md)、[session-service](../../../../openspec/specs/session-service/spec.md)、[generation-channel](../../../../openspec/specs/generation-channel/spec.md)、[workflow-channel](../../../../openspec/specs/workflow-channel/spec.md)、[interactive-channel](../../../../openspec/specs/interactive-channel/spec.md)、[loop-channel](../../../../openspec/specs/loop-channel/spec.md)、[tool-conversations](../../../../openspec/specs/tool-conversations/spec.md)、[conversation-delegation](../../../../openspec/specs/conversation-delegation/spec.md)、[session-configuration](../../../../openspec/specs/session-configuration/spec.md)。本规范不另定义行为版本或跨语言数据卷格式。

## Requirements

### Requirement: 原生 crate 与显式宿主装配

Rust SDK SHALL 以本语言 crate 提供 `AgentServer`、`Session`、channel 定义和可选 HTTP 装配入口。宿主 SHALL 使用 `ServerOptions` 与普通 trait 实现提供业务 handler、授权和凭据解析，模型协议由 `Protocol` 注入；SDK 不依赖其他语言进程执行工作，也不引入业务客户端注册容器。

下游 API SHALL 由 crate root 的显式 re-export 构成；journal、history 投影和 attempt 类型等运行时内部模块 SHALL 保持 crate 内部可见，不通过集成测试路径公开。公共 trait 签名涉及的类型 SHALL 能通过 crate root 导入。

#### Scenario: 应用只使用 SDK
- **WHEN** 应用提供 `Handler`、`Authorizer` 和 `CredentialResolver` 并创建 `AgentServer`
- **THEN** 应用可直接创建 session、提交输入和等待结果；HTTP 由应用另行调用 `create_http_router` 装配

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

Rust 运行时 SHALL 以具名 struct 表达模型 attempt 的必需字段，以 enum 表达结果与带完整错误字段的失败，未终结 SHALL 保留结果未知。采样、重试、usage 更新和摘要额度读取 SHALL 使用该工作类型，在通用 JSON journal 边界转换，不保留平行 typed cache 或第二账本。serde SHALL 保留现有扁平字段、未知扩展及计量缺失语义；开放业务正文仍可使用 JSON。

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

Rust SHALL 通过角色 `end` JSON Schema 和 crate root 的 `WorkflowContext::investigate` 实现共同 [workflow-channel](../../../../openspec/specs/workflow-channel/spec.md) 的调查完成合同。内建工具 SHALL 进入原执行、参数校验、证据、配对及恢复路径；实际模型工具和 system 完成义务随 session 定义冻结。调查终态 SHALL 只关联原成功 callRef，公开候选通过同一证据投影，父 handler 通过原 `save`/`finish` 资格边界采用。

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

records 与默认提交序号 SHALL 在同一异步状态锁内捕获，分页 SHALL 仅包含边界内已配对的调用，按终结提交位置/调用身份稳定排序。整个 page 的 JSON UTF-8 字节和项数 SHALL 有界，参数与证据超过内联/页预算时 SHALL 返回原值引用，分片读取 SHALL 绑定调查、submission、调用、字段与可选固定提交位置。每次交付 SHALL 复查当前来源和实际工具参数的 read 权限，不调用执行资格检查、模型、工具或 resume，也不维护第二账本。

#### Scenario: 终态重启只读大值
- **WHEN** 外部 crate 重开终态 session 并持有原调查和大值引用
- **THEN** 当前获准读取者可分页还原原 JSON 和 hash；失权或越调查引用被拒绝，读取不会创建模型或工具工作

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

Session::usage SHALL 固定完整物理 Records/seq，再在锁外执行当前基础 read 授权及交付复核，覆盖所有分支和 loop 轮。调查 SHALL 绑定原 requestId 与 workflow/loop 的实际根调查 ref；投影沿冻结 parent key/turnId 纳入监督后代，不暴露 child 别名或 interactive 调查入口。ask SHALL 使用目标 role 的 selected key、发送方原 conversation/submission 归属，interactive 输入范围包含所属 child。分组排序、null/zero、checked_add 溢出及 HTTP 错误遵守根 usage 合同。

#### Scenario: 授权等待期间新计量提交
- **WHEN** 查询已经捕获原 Arc 快照，等待授权期间当前 attempt 继续提交
- **THEN** 本响应保持原记录与 commitSeq，下一次可见新值；失权或关闭仍拒绝交付

#### Scenario: 仅模型或正文来源不可用
- **WHEN** 当前主体基础读取权成立而旧目录、实现、凭证或正文来源不可用
- **THEN** SDK 可打开句柄并读取数字；正文接口继续独立核对其来源，不为数字查询恢复业务


### Requirement: Tokio 父子 conversation 的原提交边界

Rust SHALL 以同一 session 的 conversation、ToolCall、request 和 journal 实现根 [conversation-delegation](../../../../openspec/specs/conversation-delegation/spec.md)，由 Tokio 子任务执行子 conversation。子任务的提交资格 SHALL 通过 task-local conversation 身份、原 session epoch、所属 submission、父 turn 与祖先终态共同复核；本地 watch 取消只作用于目标子树，不能把子项失败写成整个输入停止。父级完成 SHALL 等待子任务清理。

`conversation_create`、`conversation_observe`、`conversation_cancel` 与 `conversation_message` SHALL 作为 SDK intrinsic ToolCall 进入原配对、当前授权与恢复路径，不借用宿主 ToolHandler 或外部工具许可。`observe(wait=true)` SHALL 先订阅 commit 通知再读状态；挂起的是原调用 future，不登记模型 attempt、新 turn 或轮询请求。

#### Scenario: 等待父级与正在运行的子项通信
- **WHEN** 模型和外部工具并发名额均为 1，父级挂起 observe，子项通过 ask/send 协调
- **THEN** 等待不占并发名额，ask 使用独立冻结无工具请求，send 的原回执与收件事实同提交保存；接收者只在闭合边界消费，主消息投影保留 senderConversationId，模型消息保留正文来源标记

#### Scenario: 子任务中断与当前权限复核
- **WHEN** 子任务被取消、父级停止、运行时关闭或收到迟到外部结果
- **THEN** 原同锁资格阻止迟到采用，局部 ToolContext watch 传播子树停止，其他子项可继续；恢复复用闭合调用及原未完成创建、消息、问答和观察，ask 固定 sourceCommit 与原调用来源引用并递归复查出生工具上限和当前读取权

#### Scenario: 限深与投影隔离
- **WHEN** 子项达到 channel 的 maxGeneration 或模型伪造更深的 create 调用
- **THEN** 工具 schema 与提示不暴露 create，实际派发仍独立拒绝；子项模型流及历史不写入 interactive 主消息或 partial，usage 通过原 submission 汇总，并将 ask 请求保留为独立 purpose
