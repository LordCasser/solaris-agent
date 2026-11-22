# native-runtime Specification

## Purpose

规定 Solaris Rust SDK 的原生实现约束:crate 与导出面、tokio 运行时与 `std::sync::Mutex` 提交锁模型、错误映射(`src/errors.rs` 单一 `Error` struct)、依赖与 feature 边界、内容寻址 artifact 与持久预算、已提交记录的解释层落点,以及每条约束在 `rust/src/` 内的模块位置。共同功能、公开 API 字段、幂等、授权、停止、冻结请求和恢复语义由根 OpenSpec 规定;本规格只说明 Rust 如何兑现它们,链接[根共享规格](../../../../openspec/specs/),不复制行为条款,也不另行定义公开行为。

本规格按语言分层引用:[multilanguage-sdk](../../../../openspec/specs/multilanguage-sdk/spec.md)(原生边界与版本)、[session-service](../../../../openspec/specs/session-service/spec.md)(接纳、恢复、卷独占)、[session-configuration](../../../../openspec/specs/session-configuration/spec.md)、[generation-channel](../../../../openspec/specs/generation-channel/spec.md)、[interactive-channel](../../../../openspec/specs/interactive-channel/spec.md)、[workflow-channel](../../../../openspec/specs/workflow-channel/spec.md)、[loop-channel](../../../../openspec/specs/loop-channel/spec.md)、[tool-conversations](../../../../openspec/specs/tool-conversations/spec.md)、[timeline-branches](../../../../openspec/specs/timeline-branches/spec.md)、[model-catalog](../../../../openspec/specs/model-catalog/spec.md)、[usage-statistics](../../../../openspec/specs/usage-statistics/spec.md) 与 [conversation-delegation](../../../../openspec/specs/conversation-delegation/spec.md)。

实现位于 `rust/src/`(单 crate `solaris-agent`,edition 2024,`rust-version = "1.89"`),本规格的每条约束都以该树中现有文件或目录为落点并可在其中核对;落点路径相对 `rust/`。重写后从零生长的 crate 只实现进程内 SDK:HTTP/SSE 交付、认证与部署归使用方,crate 内没有 http/adapters/skill 目录,`axum` 既不是直接依赖也不是 dev 依赖。根合同已规定而当前没有 Rust 实现落点的能力(MCP 工具、配置/技能运行时选择;个别条款保留的 watch/预览单列语句是既有陈旧)不在本规格登记;它们的缺口由根合同与[实现矩阵](../../../../docs/implementation-matrix.md)记录,不因本文件存在而被视为已交付。

开发中的提交者能力由 `session/admission.rs` 在持锁提交时保存，`core/execution/interactive.rs` 绑定冻结请求，`core/tool/` 在轮询宿主工具 future 前复查执行资格。MCP 策略在 `definitions/mcp_tool.rs` 装配，依旧通过可选 `mcp` 特性启用。 [根变更](../../../../openspec/changes/2026-11-19-tool-submitter/design.md)

## Requirements

### Requirement: 模型派发使用同一次目录绑定

`session/configuration.rs` SHALL 在会话的 channel、命名配置和委派目标范围提供完整模型 key 的 Provider 与目录项。`core/model/selection.rs` 用该解析结果生成采样身份，并在冻结请求续发前验证身份。`core/execution.rs` 及各派发策略以该 key 进行 `execute` 授权，再按配对的 Provider 取凭证。`core/execution/compaction.rs` 从源请求复制摘要的冻结模型身份。指纹、wire 名及旧记录规则见 [根模型绑定设计](../../../../openspec/changes/bind-model-execution/design.md#目录绑定)。

#### Scenario: 会话选中不同 Provider 的条目
- **WHEN** `selection.rs` 为输入解析出的条目属于另一个已绑定 Provider
- **THEN** 同一个采样绑定传给请求构建和派发，`execute` 使用完整 key，凭证解析使用绑定的 Provider

### Requirement: 显式主turn终态引用由storage可逆编码

Rust SHALL 由私有 `storage/response.rs` 在原整candidate前置校验中，核 `turn:<turnId>` 第一层显式responseRef与原answer的turn/input/主key、原非空opaque CID及stop正文；主CID不使用固定字面值或最新镜像。物理只省output，冷开在canonical之后与原message/attempt同阶段还原，再继续nested/cache。具体归属、无配对消息约束、整批I/O先后和完整坏尾语义链接根[F11 主终态合同](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md#主对话纯文本终态的显式引用)。无ref旧turn与深层业务JSON保持opaque。storage 不决定完成或生产引用。实际主普通回答 SHALL 沿 `core/execution/interactive.rs::after_result` 在原 attempt 采用成功后，把本次 `(result, final reference)` 借用交给 `session/interactive/coord.rs::complete_turn`；`close_turn` 在原同一 SessionState 锁内复核 running、closing、停止与 pending，只有这次 effective completed 终态保存 ref，assistant 在原批保存独立完整 blocks 与同 ref。claim 推迟时不发布旧候选引用；end、failure、generation、host finish 不推断 plain 引用。完成后 `pump` 保持原独立提升批。该生产链已通过父代42项组合与独立 main10／terminal9复核；调查和child纠正的当前生产约束见下条。

#### Scenario: 主终态引用冷开还原
- **WHEN** interactive 普通回答带显式 turn.responseRef 提交，随后冷开读取
- **THEN** storage 在正文 I/O 前核验原 turn/input/主 key，冷开还原 output；坏引用整批拒绝，无 ref 旧 turn 保持原形状

### Requirement: 显式直接缓存引用由storage核固定继承成员

Rust SHALL 在私有 `storage/response.rs` 对 workflow.requests 第一层显式 responseRef 核对 canonical 正文、direct原归属、checkpoint 当前 input及loop轮身份。跨input SHALL 单向复用纯 records/timeline 的 checked_timeline/visible，将精确head祖先seq集合及上界交Journal提供的必需只读snapshot闭包；只接受source input及checkpoint匹配、同stable key完整逻辑条目，不以latest singleton或连续区间推断。具体身份及损坏语义链接根[F11 缓存合同](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md#直接-request-缓存的引用与检查点归属)。整candidate在正文I/O前校验，物理只省text，冷开canonical／原消息attempt／嵌套／cache四阶段还原并保changes顺序；无ref旧条目和深层业务JSON opaque，不引入Session/History依赖或新账本。实际direct生产者 SHALL 从本次prepare得到的reference沿原Context.sample交commit_sample，并传 `checkpoint::with_request(..., Some(reference))`，不采信provider同名字段或相等正文。

#### Scenario: 直接缓存按精确祖先复用
- **WHEN** workflow.requests 引用跨 input 缓存且 source input、checkpoint 或 stable key 不匹配
- **THEN** 引用被拒绝或回退 canonical，不按 latest 或连续区间推断；合法引用保持原 changes 顺序

### Requirement: 直接缓存checkpoint绑定当前input

Rust SHALL 由纯 `records/checkpoint::bind_input` 校验并完整克隆可选内部 inputRef；正常首次成功缓存绑定 canonical requestId，已有字段须相同。`session/handle::commit_sample` SHALL 在原 qualified gate→state 闭包内，从最新 checkpoint 绑定后合并稳定 key，继续与原 attempt/result 一批采用。`session/continuation` SHALL 捕获固定 head 实际所选 source.requestId，在原 staging 中只对已有字段核对后重绑定，legacy 缺省不回填。原归属、完整 metadata、loop 空 maps 和拒写语义链接根[F11 缓存设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md#直接-request-缓存的引用与检查点归属)。不添加 revision、宿主回调、时钟或第二份状态；显式ref编码与真实生产已沿同一合同接通，缓存命中仍复用原text，不重新求progress。

#### Scenario: 首次绑定与 continuation 重绑
- **WHEN** 首次成功缓存或 continuation 在固定 head 上恢复 checkpoint
- **THEN** bind_input 只接受与 canonical requestId 相同的已有 inputRef；legacy 缺省不回填，坏值拒绝

### Requirement: 普通文本纠正在原反馈批消费本次已采用响应

`core/execution/workflow/investigation.rs` SHALL 用原成功attempt返回的adopted bool选择实际本地final reference：Some时在原assistant＋FEEDBACK两消息批保存原text、完整ordered blocks和responseRef，None保原纯文本；反馈user不携blocks或ref。`core/conversation/delegation/child.rs` SHALL 在未采用时直接退出，采用成功的普通文本分支才把该result和reference交给`remember_plain`；stop_text校验后，在原qualified同一state锁内复核child仍working、原turn绑定未变且Session未closing，然后沿原append_messages／append／apply写原两消息批。跳过纠正不撤销已采用canonical result与usage，不新增授权、时钟或模型派发。

身份、物理去重与冻结payload的可逆展开沿既有storage合同；caller不取provider自报ref，不按相等正文或latest记录推断。父代两链与原委派入口31项组合、独立新目标12项通过，默认HTTP wire／E、大正文350000 UTF-8 bytes单artifact和cold零采样有定向证据。新停止用例覆盖采用前；采用后窗口由原qualification和最终同state锁裁决，未在这对新目标强行加入测试入口。

#### Scenario: 纠正只在采用成功时保存引用
- **WHEN** 调查或 child 的普通文本纠正拿到 adopted=true 与本地 final reference
- **THEN** assistant 与 FEEDBACK 同两消息批保存原 text、blocks 与 ref，反馈 user 不携模型内容；未采用保持原纯文本

### Requirement: 工具声明在原提交路径消费已采用响应

Rust SHALL 由实际执行 caller 把 `Option<(&Value, &str)>`（已采用 result、实际最终 requestRef）传到 `core/tool/batch.rs` 与 `receipt.rs` 的原声明提交路径。主执行与 child 只在原采用成功分支传值，workflow／loop 调查依据原采用 bool 选择；receipt SHALL 克隆正文和有序 blocks，ref 只使用独立参数，不采信 provider JSON 的同名字段。缺省保持原空正文声明；replacement 只传实际派发的最终 ref，不反查最新请求。原声明先提交、parallel 占位、资格与停止边界保持，正文和归属校验仍归 storage。共享可观察语义链接根[F11 响应设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md#assistant-消息引用的下一增量)，plain主终态和纠正消息的实际生产见本规格对应条款；直接缓存的当前实现见本规格对应条款。

#### Scenario: 工具声明使用实际最终引用
- **WHEN** 主执行、child 或调查在采用成功后提交工具声明
- **THEN** receipt 克隆正文与有序 blocks，ref 只取独立参数；缺省保持空正文，不反查最新请求

### Requirement: 原assistant引用由storage按保存生命周期可逆编码

Rust SHALL 在私有 `storage/response.rs` 中核对显式 `message:<CID>:<index>` 引用的原 request.historySource key/CID 与 owner turn/input，复用 canonical result 内容校验；消息正文与 blocks、反序同批、字段省略与损坏语义链接根[F11 消息引用合同](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md#assistant-消息引用的下一增量)。storage 不使用最新 conversation 镜像重绑旧 CID，不执行消息业务采用或授权。逻辑 snapshot／versions 仍完整且零正文附件 I/O，原 helper 的单元模块用真实 Journal 证明持久边界；实际消息 producer 另项接线。

#### Scenario: 消息引用按原生命周期还原
- **WHEN** message:<CID>:<index> 引用原 request.historySource 与 owner turn/input
- **THEN** storage 只复用 canonical result 并核对原 CID，不按最新 conversation 重绑；逻辑 snapshot 仍完整

### Requirement: 冻结payload按原消息身份可逆编码

Rust SHALL 在同一私有 `storage/response.rs` 对 `request.messages` 第一层显式 assistant 引用，复用原消息生命周期规则，并按新旧 source key/CID、实际原消息与除正文外全部 metadata 核对；物理只省 content/blocks。冷重放 SHALL 按 canonical request、原消息/attempt、嵌套消息三阶段还原后，按原 changes 顺序发布。具体归属、完整批候选、I/O 顺序与损坏语义链接根[F11 冻结引用合同](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md#冻结-payload-中的-assistant-引用)，不在此增加 purpose 策略或业务采用。纯 `core/context/messages.rs` 保留显式引用 assistant 的完整原 JSON，无引用 assistant 保留旧投影及显式 blocks；实际端点白名单与唯一 estimator 仍归 Chat Completions adapter。真实 Protocol 和本地 HTTP 验证这条冻结/存储/wire 边界，不代替实际消息生产者验收。

#### Scenario: 冻结 payload 分段还原
- **WHEN** request.messages 第一层显式 assistant 引用与新旧 source key/CID、原消息 metadata 一致
- **THEN** 冷重放按 canonical request、原消息/attempt、嵌套消息三阶段还原并保持 changes 顺序；不符为损坏

### Requirement: 摘要writer与reader共享纯材料规则

Rust SHALL 在 `core/context/compaction.rs` 的原范围与滚动选择之后使用 crate 内 `summary_material`，由 `session/request_material.rs` 的冻结 summary body 核对复用。表示与已知损坏语义链接根[F11 单份正文合同](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md#摘要请求中的单份正文)，reader 仍按原完整范围选择 producer 并在锁外进行当前授权，不用较短材料替代原来源。该纯规则不读 Journal／资产／时钟，不改变预算门或共同 schema；受控完整历史 fixture 的通过不能代替后续 producer 和冻结消息引用集成。

#### Scenario: 摘要材料规则单一来源
- **WHEN** 摘要 writer 与 reader 处理同一闭合范围
- **THEN** 两者使用同一 summary_material 纯规则，reader 按原完整范围授权，不读 Journal/资产/时钟或替换原来源

### Requirement: 原响应读取由Session固定快照并在锁外授权

Rust SHALL 在 `session/response.rs` 提供 `Session::response(&str) -> Result<Value>`，由 `core/surface/response.rs` 纯投影原 result，`session/request_material.rs` 恢复原请求的固定材料窗口，`session/fact_read.rs` 复用原 producer 当前 read。原 SessionState 短锁只捕获完整物理 records/order/seq 与 committed owner；宿主回调和附件读取 SHALL 在锁外执行，使用捕获的 timeline 关系及原不可变版本，不能在回调后重绑 latest head 或 conversation 身份。模型 read 使用现有 JSON access 的可选 model 传原完整 key、空 sources、无 tool。返回字段、材料选取与错误语义链接根[受控响应合同](../../../../openspec/specs/session-service/spec.md#requirement-已提交模型响应的受控读取)和[F11 响应设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md)，不另造公共响应类型、执行句柄或授权动作；不访问当前目录、执行 History 准备、时钟、业务或 recover，不写 Journal。

#### Scenario: 响应读取固定原版本
- **WHEN** 冷开或 live session 读取原 requestRef 的完整响应
- **THEN** 短锁捕获原 records/order/seq 与 owner，锁外按该版本授权并投影，不重绑 latest head、不派发模型或写 Journal

### Requirement: 原请求数值预算的固定读取落点

Rust SHALL 在 `session/context.rs` 提供 `Session::context(&str) -> Result<Value>`，用原 SessionState 短锁捕获完整物理 records、commitSeq 和 committed owner，锁外复用 usage 的 metadata read 两次检查。`core/surface/context.rs` SHALL 只解释该 request 的原 contextBudget，原归属由 `core/surface/request.rs` 与 usage 共用，不读取 payload/attempt/附件或当前模型目录。请求构造和压缩替换的冻结依据分别由 `core/model/request.rs` 与 `core/execution/compaction.rs` 维护；缺失值、数值约束与当前权限语义链接根 [单次请求预算快照](../../../../openspec/specs/tool-conversations/spec.md#requirement-单次请求预算快照) 及 [F11读取设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-surface.md#原请求预算的冻结依据)，不另定义共享 DTO。

#### Scenario: 数值查询不依赖可执行实现
- **WHEN** 冷开原请求后当前模型目录与工具实现已改变，调用方读取原 requestRef 的预算
- **THEN** 从原物理记录返回同一冻结数值，经当前基础 read 交付，不派发模型/工具、读取材料附件、调用时钟或回填日志

### Requirement: 同阶段调查资格由原 Context 共享门裁决

Rust SHALL 通过 `core/execution/workflow/invocation.rs` 中 Context clones 共享的短 Mutex gate 登记和释放在途稳定 key，RAII guard 覆盖所有返回与 future drop；gate 不持检查点或Journal，不跨 await 或宿主回调。后续 save/finish 的最终提交 SHALL 以统一 gate→SessionState 锁序复查资格及空集合，授权和输出回调均在锁外，链接根 [workflow-channel](../../../../openspec/specs/workflow-channel/spec.md#requirement-同一-advance-显式组合不同调查)。候选在原 SessionState 锁内从最新 checkpoint 合并，不复制并行检查点所有者。

共享执行、工具与委派 SHALL 只消费 `execution/qualification.rs` 的可选原 `Arc<dyn Qualification>`；先在锁外读原期限时钟，再以 permit 持有 gate→state 完成同步 append 和完整镜像。workflow 创建的 child／孙级沿创建链捕获同一原资格，冷恢复、主 turn 与普通 child 为 `None`。run 的关闭保护 SHALL 早于宿主 advance 构造，覆盖同步 panic、异步失败与 drop；本地后代取消与有限 join 不改变 Unknown 的持久 blocked／child 事实，全部原 pending attempt 仍由 Session 结算。

#### Scenario: 同 key futures 同时被驱动
- **WHEN** 两个 Context clone 在同一 invocation 驱动相同调查 key
- **THEN** gate 只准一个登记，另一个在新外部动作之前拒绝；有效guard释放后key可按原候选缓存读取

### Requirement: 主 steer 在原 SessionState 锁内裁决

Rust SHALL 按根 [interactive-channel](../../../../openspec/specs/interactive-channel/spec.md#requirement-steer-在主-step-边界纳入) 与 [S5 设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s5-steer.md)，通过 `Session::steer` / `steer_on_branch` 复用 `session/admission.rs` 的原接纳所有者；`session/steer.rs` SHALL 从原 SessionState 派生 pending、有效期限和共享结果，不持有另一份状态或 driver。`core/execution/interactive.rs` 的主循环在原工具批配对后与完成门调用这些端口；`session/interactive/coord.rs` 的最终成功提交 SHALL 在同一把 SessionState 锁内重新检查并 claim，存在有效输入则返回 deferred。

已配对的工具回执 SHALL 先于随后认领的 steer 消息；成员、消息、conversation 计数与收紧的 turn deadline 只在 append 成功后 apply。终态 fallback、取消、恢复与 FIFO SHALL 使用原 session 协调路径；冷重放不启动模型或 claim。取消以原 turn.requestId 的 Submission 管理有限收尾，已绑定输入的结果从已提交 turn 投影。

#### Scenario: 完成与 steer 接纳竞争同一把锁
- **WHEN** 一个线程提交候选，另一个线程接纳主 steer
- **THEN** 接纳先提交时最终完成锁内 claim 并延后；完成先提交时新 steer 沿普通 next-turn 接纳，不绑定已闭合 turn

### Requirement: crate 根导出面与宿主回调形态

> 来源:旧 native-runtime「原生 crate 与显式宿主装配」+「Rust 类型与 JSON 边界」;改写(旧 `create_http_router`、`Handler`/`ToolHandler`/`BoundTool`/`CredentialResolver` trait 与 `ToolContext.deadline_at` 已随重写删除;新树只有三类导出与函数回调)。

`src/lib.rs` 的公开面 SHALL 只由三类构成:服务入口及其签名需要的类型、channel/工具工厂、错误,加上 F8 的时间来源注入点(`Clock`/`use_clock`)。`src/storage`、`src/records`、`src/session` 的内部类型 SHALL 保持 `pub(crate)` 或私有,集成测试目录 `rust/tests/` 作为独立 crate 只看得见 `pub` 项,因此记录层与压缩规则层的自检按本语言惯例留在文件内 `#[cfg(test)] mod tests`。宿主扩展 SHALL 以函数回调而非 trait 对象簇注入:`src/definitions/tool.rs` 的 `Parse`/`Execute`/`ToModel`、`src/definitions/workflow_channel.rs` 的 `Initial`/`Advance`/`ValidateOutput`、`src/definitions/generation_channel.rs` 的 `ReadOutput`、`src/session/handle.rs` 的 `Authorize`/`ResolveCredential` 都是 `Arc<dyn Fn(...) + Send + Sync>`(`Execute`/`Advance` 返回 `BoxFuture<'static, ...>`);唯一的公开 trait 是 `src/llm.rs` 的 `Protocol`。Rust 侧方法名与字段名 SHALL 用 `snake_case`,持久记录与授权描述 SHALL 用共同拼写(`sessionId`、`requestId`、`turnId`、`callRef`、`deadlineAt`、`scheduledAt`、`nextAt`、`maxOutputTokens`),不得由 Rust 标识符自动推断共享 JSON 字段名。crate SHALL NOT 创建 tokio 运行时:全树没有 `Runtime::new`/`#[tokio::main]`,驱动任务由宿主已有的运行时承载。

#### Scenario: 下游 crate 只经包根装配
- **WHEN** 外部 crate 只提供 `ServerOptions`、channel/工具声明与回调并调用 `AgentServer::create`
- **THEN** 装配、提交与等待全部经 `src/lib.rs` 导出的名字完成;`Journal`、`SessionState`、`records::*` 与 `core::*` 不出现在公开面上

#### Scenario: 回调永不进入持久数据
- **WHEN** 审阅任一批次写入的 JSONL 行或 artifact 文件
- **THEN** 其中只有声明值、记录与证据数据,没有闭包、函数指针或类型名称的可执行表示

### Requirement: 普通工具组 future 归原驱动任务所有

Rust SHALL 在 `core/tool/parallel.rs` 消费根 [工具批合同](../../../../openspec/specs/tool-conversations/spec.md)与 [S6 设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s6-tools.md),缺省路径保留 `batch.rs` 的原串行实现。组内 future SHALL 由原驱动任务等待,用既有取消通知和原绝对 deadline 约束,不通过 `tokio::spawn` 创建脱离原生命周期的工具任务。`receipt::start_group` SHALL 在原同步锁边界提交派发 prepared 与标记;回执与消息索引仍由同一驱动按组收束,不让并行 future 分别写 Journal。`delegation::state::suspended_wait` SHALL 排除显式未派发的 observe 占位,系统入口只处理当前调用的 admission,保留原授权合同与已接纳等待的恢复路径。

#### Scenario: 原驱动在组等待时停止
- **WHEN** 取消、关闭或原 deadline 终止组等待
- **THEN** 原驱动 drop 组内 future,后组不启动,恢复仍从原 Journal 派发事实判断,不依赖独立任务清单

### Requirement: 提交与状态镜像位于同一个同步临界区

> 来源:旧 native-runtime「共享句柄与资源归属」+「Tokio 任务与提交资格」;改写(新树没有 Records/Arc 快照、`StateGuard`、epoch、观察器代次与许可池,串行性由 `std::sync::Mutex<SessionState>` 的同步临界区承担)。

`src/session/handle.rs` 的 `Session::lock()` SHALL 返回 `std::sync::MutexGuard<'_, SessionState>`,并采用 `unwrap_or_else(|poisoned| poisoned.into_inner)`:panic 展开后状态仍可读,由驱动器护栏决定终态。批次校验、`Journal::append` 与 `SessionState::apply` SHALL 在同一次锁持有内顺序完成(`submit`、`commit_stop`、`commit_checkpoint`、`commit_sample`、`open_running` 都是这一形状),因此并发任务只能看到整批或零批事实。任何 `.await`、宿主授权回调与远端 I/O SHALL 发生在锁外:`core/execution.rs` 的 `prepare`(追加 request、`check("execute")`、解析凭证)与 `dispatch`(`run_attempt` 加协作取消等待点)都不持 `SessionState` 锁。等待返回后 SHALL 复查已提交事实而不是沿用挂起前的内存值:`session/state.rs` 的 `settled_for` 与 `core/tool/receipt.rs` 的 `open_running`/`close_late_result`/`stage_stranded_closures` 使迟到写入成为空操作。`server/agent_server.rs` 的 registry SHALL 用另一把 `Mutex<HashMap<(String, String), Arc<Session>>>`,锁只在同步查表与登记时持有,跨 session 的结算在锁外 await。当前实现没有许可池、存储锁与 `spawn_blocking`,本规格不为它们规定语义。

#### Scenario: 并发任务同时提交
- **WHEN** 同一 session 的两个驱动任务各自组装批次并提交
- **THEN** 每个批次整体出现在 `Journal::records()` 与内存投影中,读者不会看到半批事实,也不会出现同一条记录的两个中间版本

#### Scenario: 授权挂起期间落盘停止决定
- **WHEN** 一次工具派发停在宿主授权回调上,另一任务提交停止决定并闭合该 turn 的未配对调用
- **THEN** 授权返回后该调用按收束原因闭合为 `not-executed`、零外部动作;`core/tool/batch.rs` 的 `dispatch_allowed` 在派发前复查 `input_settled`,已闭合的 call 不被改回 running

### Requirement: Journal 是单写者追加与发布边界

> 来源:旧 native-runtime「单个 journal 的同步提交边界」;改写(新树 `Journal` 是同步类型、无 crate 内公开入口、无 `spawn_blocking` 承接,并补齐逐行重放与批次级校验规则)。

`src/storage/journal.rs` 的 `Journal` SHALL 是每 session 一个追加式 JSONL 文件(`server/agent_server.rs` 按 `data_dir/<channel>/<sessionId>.jsonl` 打开),每批一行 `{version:1, seq, changes}`,不引入数据库、作为第二权威的索引或跨 session 日志。Journal MAY 另行发布由 canonical JSONL 重建、可整体删除的派生读索引;索引缺失、版本不识、前沿或摘要失配时 SHALL 整体回退到日志重放,不得部分采用或把索引当作提交权威。`append` SHALL 依次:句柄存在性检查(关闭后 `session-closed`/503)→ faulted 检查 → `validate_changes`(非空、每个变更是带合法 id 与 value 的对象、批内 id 唯一,否则 `invalid-change`/400;id 只校验非空、ASCII 字母数字起始、后续允许 ASCII 字母数字与 `-`/`_`/`.`/`:`,不设字符数上限、不解释业务前缀;公开 requestId 长度仍由 session 入口校验,内部命名空间不缩短根 [session-service 持久接纳](../../../../openspec/specs/session-service/spec.md#requirement-持久接纳与原-id-去重) 的身份范围)→ `encode_line`(`serde_json::to_string` 失败 → `invalid-json`/400,单行 >1 MiB → `record-too-large`/413)→ `write_all` + `sync_all`。写入或落盘任一失败 SHALL 置 `faulted` 并以 `storage-failed`/503 拒绝本次及全部后续追加,坏写不占 `seq`、不提交记录;成功后 SHALL 先更新 `records`(变更 id → 最新 value)与 `seq` 再返回该序号。冷重放 SHALL 只读最后一个换行之前的完整区域,逐行以"下一批的完整判据"校验 `version`、`seq` 从 1 连续与变更形状,任何偏离(含 UTF-8 解码失败)SHALL 以 `corrupt-session`/503 拒绝且不修改文件。`Journal` 只校验批次形状,不解释记录语义;记录关系的校验归 `src/records/` 与 `src/core/context/compaction.rs`。

`src/llm.rs` 的 `Protocol::stream` SHALL 每逻辑调用恰好被 `core/model/attempt.rs` 调用一次;crate SHALL NOT 隐藏重发。默认 `ChatCompletions` 使用 `reqwest`,该依赖 SHALL 只经 `src/llm/chat_completions.rs` 触达(全树唯一使用点),其余模块只依赖标准库、`serde_json`、`sha2`、`uuid`、`chrono`、`futures-util`/`async-stream`/`async-trait` 与 `tokio` 的已声明 feature。

`Cargo.toml` SHALL 保持 lib-only:`[package]` 为 `solaris-agent` 0.1.0/edition 2024/rust-version 1.89,默认 `[dependencies]` 固定为 async-stream、async-trait、chrono(default-features off + clock/std)、futures-util、reqwest、serde_json、sha2、tokio(feature 仅 macros/rt/rt-multi-thread/sync/time)、url、uuid,`[dev-dependencies]` 只有 tempfile。可选依赖只有 `rmcp` 3.9.0,挂在默认关闭的 feature `mcp` 上(client、transport-child-process,以及内存双工测试需要的 server 与 transport-async-rw);feature 关闭时这些代码不编译,核心依赖不增加。`axum`、`thiserror`、`anyhow` 与任何 HTTP 服务端 SHALL NOT 是直接依赖(`thiserror` 只作为第三方传递依赖出现在 `Cargo.lock`,crate 源码不使用它);本 crate 自己的 tokio feature 集合不含 `net`/`fs`/`io-util`/`process`/`signal`,因此默认构建结构上不监听网络、不自行读取进程信号。`process`/`io-util` 只在启用 feature `mcp` 时由 rmcp 的 stdio 传输带入。提示词文本资产 SHALL 经 `include_str!` 编译进 crate(`src/core/context/prompts/foundation.rs` 的 `BASELINE`/`GUARD`、`src/core/context/prompts/compaction.rs` 的 `SUMMARY`),使 crate 无构建脚本、无运行时资产查找。

#### Scenario: 批次追加抛错
- **WHEN** `write_all` 或 `sync_all` 失败(经 `Sink` trait 注入),或只完成部分追加
- **THEN** 不发布本批记录与序号,调用方得到 `storage-failed`/503,该 Journal 进入 faulted;后续 append 一律拒绝,不以旧内存快照继续确认成功

#### Scenario: 冷日志中间坏行
- **WHEN** 完整区域中间存在坏行,而其后还有合法行
- **THEN** 冷重放以 `corrupt-session`/503 拒绝整份日志,不跳过坏行、不按最终记录表掩盖中间损坏

#### Scenario: 派生读索引失配
- **WHEN** 派生读索引缺失、版本不识,或其前沿/摘要与 canonical JSONL 不一致
- **THEN** 打开整体回退为从日志重放,公开读结果与索引存在时逐字节相同;不修改日志、不采用部分索引

#### Scenario: 默认构建不编译可选 MCP 客户端
- **WHEN** 下游 crate 以默认依赖构建本 crate
- **THEN** `define_mcp_tools`、`define_mcp_tools_with_submitter_attestations`、`McpToolSource` 与 `McpSubmitterAttestation` 仍在公开面,但两个声明工厂立即返回 `unsupported-capability`(details 含 `capability: mcp` 与安装提示);`src/core/tool/mcp.rs` 不编译 rmcp 客户端,空的 `mcp_sources` 装配与本地工具执行照常

### Requirement: 尾行按完整批次判据保留或截断

> 来源:旧 native-runtime「单个 journal 的同步提交边界」中委托给根合同的"修尾"部分;改写(新树在 journal.rs 内自持分级判据,并要求补写换行后同样落盘)。

`Journal::load` SHALL 以最后一个 `\n` 划分完整区域与尾字节。尾非空时 SHALL 先按"下一批的完整判据"尝试解析(`std::str::from_utf8` 成功且 `decode(text, seq+1)` 成立):成立即认定写入已完成、只缺终止符,补写 `\n` 并经同一追加句柄落盘后按原批次重放保留;不成立才 `truncate_tail` 按最后一个完整行 `set_len` 截断并 `sync_all`。补写换行的路径 SHALL 同样 `sync_all` 后才把该批计入 `records`/`seq`,确认 SHALL NOT 依赖后续 `close()` 刷新用户态缓冲。`close()` 只释放追加句柄(之后追加返回 `session-closed`),`File` 的 drop 关闭描述符,std 无法回报该步错误,本规格不把它扩大为目录项或跨主机一致性保证。

#### Scenario: 内容完整但缺换行的尾行
- **WHEN** 末行可解析为下一个合法批次(`version`/`seq`/`changes` 形状成立)且只缺换行符
- **THEN** 补写换行并落盘保留该批次,已提交终态不被丢弃也不重跑

#### Scenario: 撕裂写入
- **WHEN** 尾字节不能按下一批判据解析(截断的 JSON、坏 `seq` 或非 UTF-8)
- **THEN** 按最后一个完整行截断并 `sync_all`,该批之后的内容丢弃,重开得到同一记录表

### Requirement: 数据卷所有权由 File::try_lock 的生存期界定

> 来源:旧 native-runtime「Rust 数据卷操作系统级独占所有权」;改写(新树不再 canonicalize 路径、没有 `VOLUMES` 进程内集合与 `storage_gate`,所有权即 `VolumeLock` 生存期)。

`server/agent_server.rs` 的 `AgentServer::create` SHALL 在解析 provider 目录、构建工具 registry、解析 channel 绑定并 `std::fs::create_dir_all(data_dir)` 之后、打开任何 Journal 之前取得 `storage/lock.rs` 的 `VolumeLock::acquire`:对 `<data_dir>/.solaris-agent.lock` 调用 `std::fs::File::try_lock`(Rust 1.89 起稳定,Unix 上是 `flock`)。`TryLockError::WouldBlock` SHALL 映射 `volume-already-open`/409 且 details 为 `{"constraint":"storage-owner"}`,打开或锁文件的其他 I/O 错误 SHALL 映射 `storage-failed`/503,不得伪装为卷冲突;取锁失败时 SHALL 不读、不写、不修复卷内任何 Journal。所有权 SHALL 由 `handle: Option<File>` 的生存期界定:`VolumeLock::close()` 置 `None` 释放,描述符 drop 亦释放,因此显式关闭、构造后失败被 drop、panic 展开与进程异常退出都由 OS 回收,锁文件 SHALL NOT 被 unlink,也不按 PID 或超时猜测失效。当前实现按传入的 `data_dir` 路径原样取锁,不做 canonicalize,因此符号链接别名指向同一物理卷时的互斥不在本语言保证范围内;该边界与跨主机/分布式语义一样,SHALL NOT 被读成根 session-service 合同的加强。

#### Scenario: 第二个进程打开同一卷
- **WHEN** 另一进程以同一路径创建服务
- **THEN** 非阻塞取锁失败并返回 `volume-already-open`/409 与 `storage-owner` 详情,卷内已有业务文件保持不变;独立目录仍可并行取得所有权

#### Scenario: 正常关闭与异常退出
- **WHEN** owner 显式 `close()`、持有者在取锁后 panic,或持锁进程被 SIGKILL
- **THEN** 锁由 `VolumeLock::close` 或文件描述符回收释放,锁文件保留;后续 owner 可取得锁并沿冷重放恢复原记录

### Requirement: 关闭按值消费服务并按序收尾

> 来源:旧 native-runtime「共享句柄与资源归属」的显式关闭部分 +「阻塞文件操作隔离」的 close 等待 owned guard 部分;改写(新树无 `spawn_blocking`/`StateGuard`/`storage_gate`;`close(self)` 按值消费使"关闭后仍可创建"在类型层面不可表达)。

`AgentServer::close(mut self)` SHALL 按值接收服务:先逐个 session `await` 其 `Session::close()`,再清空 registry,最后 `lock.close()` 释放卷所有权;单个 session 收尾失败 SHALL NOT 阻止其余 session 与锁释放。`session/stop.rs` 的 `Session::close()` SHALL 依次:置 `closing` 闸门(`AtomicBool`,与 TS 同名机制同义)→ 撤销唤醒句柄 → 快照在途 `Submission` 集合 → 撤销本 session 全部委派 child 驱动任务 → `notify_waiters()` → 逐个 `cancel()` 再逐个 `join()` → `record_stop_unknown()` → 再撤一次唤醒(结算中的轮次可能又装上)→ `journal.close()`。`closing` 生效期间在途执行只做有限本地收尾:调查候选与 workflow 终态都不提交,否则会留下"父调查已 completed 而 child 仍 working"的重放形态,把一次关闭变成不可恢复的损坏。`AgentServer::recover()` SHALL 在 registry 锁内快照 session 列表、在锁外逐个 `Session::recover()`,单个 session 的真实存储错误原样上抛,不静默当作已收尾。关闭 SHALL NOT 写停止决定或业务终态:可恢复检查点保留,后续进程沿冷重放继续。

#### Scenario: provider 忽略取消
- **WHEN** 在途 attempt 不响应协作取消,驱动任务在结算窗口内不退出
- **THEN** 已登记 attempt 以 `stop-unknown` 补记(`session/stop.rs` 的 `record_stop_unknown` 经 `core/model/attempt.rs` 的 `stopped_unknown_attempt`),Journal 仍被 `finally` 语义的收尾顺序关闭,卷所有权照常释放

#### Scenario: 结算途中 panic
- **WHEN** 某个 session 的收尾在 `close()` 里 panic 展开
- **THEN** 服务与其中的 `Journal`、`VolumeLock` 句柄随 drop 关闭,锁被 OS 回收,不留下"服务已消失但卷仍被锁住"的状态

### Requirement: 驱动任务与终态必达

> 来源:旧 native-runtime「Tokio 任务与提交资格」;改写(资格复查改为已收尾守卫与 `SessionKind` 分派;删除 epoch、watch 信号失效与许可名额语句)。

每条已接纳输入 SHALL 由 `session/handle.rs` 的 `start` 起一个 `tokio::spawn` 驱动任务,并且 SHALL 先 `submission.attach()` 登记再 spawn,使 `join` 永不漏等已结算任务。`session/driver.rs` 的 `drive` SHALL 用 `AssertUnwindSafe(...).catch_unwind()` 包住按 `SessionKind` 分派的策略(`run_turn`/`run_workflow`/`run_loop`/`run_generation`),成功、`Err` 与 panic 三路都发布终态:panic 与无法归类的失败统一按 `internal-error`,`authorization-unavailable` 走 `block_input` 检查点而非 `fail_input`,终态落盘失败时仍以同一 code 发布视图(`submission.finish`),等待方不永久挂起。协作取消 SHALL 表达为 `tokio::sync::watch`:`session/submission.rs` 的 `terminal`/`cancel`/`driving` 三个 Sender,`cancelled()` 在已取消时立即返回;`core/execution.rs` 的 `dispatch` 与 `core/tool/batch.rs` 的 execute 等待点 SHALL 用 `tokio::select!` 把它与远端等待并列,观察到取消时返回 `Dispatch::Cancelled`/`Flow::Stopped` 且不做任何收尾写入。`Submission::finish` SHALL 以 `send_if_modified` 保证第一次终态不被覆盖,只有 `blocked` 可被后续终态替换。委派 child 驱动任务(`core/conversation/delegation/child.rs` 的 `spawn`)SHALL 同样先登记后 spawn,委派 child 的取消 SHALL 向原 Submission 发取消并对 `ChildState.task` 的原句柄借用发 abort，保留唯一 slot；`quiesce_input` 或关闭的 `join_tasks` SHALL 在短 state 锁内领取各自句柄集合，在锁外 abort 后以同一个总计100ms窗口并发 await。超界仍在同步宿主回调中的任务可显式 detach，不能把 abort 当作析构已完成；closing、原 invocation 与 Journal 关闭继续阻止迟到采用。不新增任务账本、driver或配置。

#### Scenario: 驱动策略内部 panic
- **WHEN** 执行策略在某个 await 点 panic(宿主回调越界或内部不变量破坏)
- **THEN** 等待方拿到 `internal-error` 的失败投影而不是永远挂起;已保存的停止决定仍使这次收尾成为空操作

#### Scenario: 关闭后的迟到结果
- **WHEN** 驱动任务已被 abort,而远端结果在其后到达
- **THEN** 该结果被丢弃,其批次已提交进历史的调用按收束原因闭合(`core/tool/receipt.rs` 的 `close_late_result`),配对不变式在迟到后仍成立

### Requirement: 错误映射是单一 struct,不引入错误分层

> 来源:旧 native-runtime「Rust 结构化服务错误沿原事实传播」;改写(HTTP 错误体、SSE `result.error`、`Session::watch` 投影尚未交付，`find_input` 的公开输入投影由下文 Input 读取条款约束;新树只有一个 `Error`,没有 thiserror/anyhow 派生与错误 enum 树)。

`src/errors.rs` SHALL 以单个 `pub struct Error { code, status, retryable, retry_after_ms, details }` 表达全部失败,并提供 `Result<T>` 别名:服务侧错误由调用方按共同词表构造 `Error::new(code, status)`;模型协议失败 SHALL 用 `Error::model(code, retryable)`,不可重试映射 502、可重试映射 503;期限到达 SHALL 用 `Error::deadline()`(`deadline`/503 的持久终态原因,不作为对外服务错误抛出)。`From<std::io::Error>` SHALL 一律收敛为 `storage-failed`/503,保留存储失败而不伪装具体原因。`with_details(Value)` SHALL 是唯一携带 details 的入口。SDK 构造的 details 是非空 JSON object,空对象与非对象不落盘。已知构造点包括:`storage/lock.rs` 的 `{"constraint":"storage-owner"}`;`core/conversation/delegation/observe.rs` 的 `{"constraint":"wait-cycle","conversationId","targetConversationId"}`;参数校验的 `{"constraint":"arguments","field","expected"}`(`field` 从 `$` 起,`expected` 是声明类型或 `json`/`enum`/`required`/`schema`,不回显提交值);来源读取拒绝的 `{"constraint":"material-read","sourceTool","sourceCallRef","conversationId?"}`;交付读取拒绝的 `{"constraint":"material-read","conversationId?"}`(无来源调用);工具面外名字的 `{"constraint":"conversation-tools","tool","callRef","conversationId?"}`;未声明目标、代数与容量分别为 `target`、`generation`、`capacity`(后两者含 `limit`/`actual` 与调用方 `conversationId`)。工具失败 SHALL 以 `core/tool/receipt.rs` 的 `failure(code, details)` 写成 `{code, message, details?}` 落在 call 记录上,`message` 恒为 `Tool error: {code}.`。有可保存 details 时模型回执 SHALL 是 `{"error":{"code","message","details"}}`;没有时保持该短句。委派系统工具失败沿同一 `failure`/`error_text`(`core/conversation/delegation/receipts.rs`)。回执、details 与 `tool_facts` SHALL NOT 复制工具参数、结果原值或异常路径。普通 `forbidden`(用户工具、end、协调 execute)没有 details。`forbidden`/403 不得泄露目标或 session 是否存在。`tool_facts` 复制非空 object details;缺省、null 与 `{}` 省略,非对象为 `corrupt-session`/503。crate SHALL NOT 用 `Display` 承载合同:`impl fmt::Display` 只输出 code,`std::error::Error` 实现仅为满足标准库约定。

#### Scenario: 未登记 code 与 details 形状
- **WHEN** 某个失败路径构造了新的 code,或 `with_details` 收到非 object 的 JSON 值
- **THEN** status 由构造点显式给出、不依赖中央 code→status 表;details 原样成为可观察错误合同的一部分,SDK 构造点 SHALL 只传非空对象,空对象与非对象在落盘前省略

#### Scenario: 工具授权拒绝
- **WHEN** 用户工具派发的授权返回 `Decision::Deny`,或 SDK 能判定参数、来源读取、未声明目标、代数、容量或工具面外名字失败,或协调工具因当前 read 授权失败
- **THEN** 用户工具 `Deny` 回执 `forbidden`、零外部调用、call 记 `not-executed` 且没有 details;其余可判定失败的回执 JSON 与 call 记录带同一非空 details,`message` 仍是短句,都不含工具参数、结果原值或异常文本,也不泄露目标是否存在

### Requirement: 持久时间戳为 ISO-8601 UTC,按解析比较

> 来源:新增(A2;三语言同文,仅精度与时区后缀由本语言自定义)。

SDK SHALL 以 ISO-8601 UTC 文本保存全部持久时间戳(记录 `createdAt`/`startedAt`/`finishedAt`/`deadlineAt`/`scheduledAt`/`nextAt` 等),时区为 UTC。小数位精度与时区后缀的具体拼写 SHALL 由本语言实现决定,不属于共同契约。跨语言或跨进程比较时间戳 SHALL 先按 ISO-8601 解析为瞬时再比较,不得依赖字符串字典序、固定宽度或后缀拼写。

本语言实现:`util/time.rs` 用 `chrono` 渲染与解读——写入侧 `stamp` 是 `DateTime<Utc>::to_rfc3339_opts(SecondsFormat::Millis, true)`,因此恒定输出 3 位小数并以 `Z` 为后缀(`iso_at(1_767_261_600_000)` == `2026-01-01T10:00:00.000Z`);读取侧 `parse` 是 `DateTime::parse_from_rfc3339`(接受任意 ISO-8601 偏移写法并换算为 UTC),`epoch_ms` 在无法解析时给出 `None`。判定经 `now`/`iso_at`/`deadline_after`/`remaining`/`expired`,时刻出处是进程级单一可注入时钟槽 `LazyLock<Mutex<Arc<Clock>>>`(poisoning 时沿用内部值,换装须由调用方串行进行),`Clock::system()` 用真实墙钟加 tokio 定时器,`Clock::new` 与 crate 根 `use_clock` 允许宿主或测试换上纯回调时钟。期限与时点比较一律经 `epoch_ms` 取毫秒差:`remaining` 把已到或无法解析的 instant 折为 `Duration::ZERO`,`expired(None)` 为未到期而 `expired(Some(不可解析))` 按已到期(停发优于无限等待)。`records/loop.rs` 的固定时点算术(`point`/`passed_point`/`next_after`/`later`/`request_id`)在 `epoch_ms`/`iso_at` 上换算,不比较原始字符串;`core/conversation/delegation/wait_graph.rs` 的等待与 `core/model/attempt.rs` 的有界等待读同一个 `remaining`。

#### Scenario: 同一时点的不同拼写
- **WHEN** 比较 `2026-11-03T12:00:00+00:00`、`2026-11-03T12:00:00.000000+00:00` 与 `2026-11-03T12:00:00Z` 三种持久时间戳
- **THEN** 三者解析为同一瞬时并判等;实现不得以字典序比较,因为字典序会把同一瞬时判出先后

#### Scenario: 跨重启的期限判定
- **WHEN** 持久期限由本进程写入、由重启后的进程读取,或同一 session 内混用带小数与不带小数的时刻
- **THEN** `remaining`/`expired` 按解析瞬时判定,过期输入按 `deadline` 收尾,不因写法差异误判

### Requirement: 声明层只做构造期校验并交回冻结值

> 来源:旧 native-runtime「Rust 类型与 JSON 边界」+「Rust 单 provider 目录与冻结目录 key」的装配部分;改写(新树没有 `implementation_hashes`,provider 仍是 JSON `Value`;skills 目录只在声明期记下,扫描见下一条)。

`src/definitions/` SHALL 是纯声明层:每个工厂收到宿主声明、校验后交回冻结值,不做 I/O、不依赖执行器。`channel.rs` 的 `valid_name`(字母数字起始、允许 `-`/`_`、≤64)、`tool.rs` 的 `define_tool`(名称形状 `invalid-tool`、十个保留名 `end`/`read_artifact`/`recall`/`search_tools`/`search_skills`/`load_skill`/四个 `conversation_*` → `reserved-tool-name`，已采用压缩的 answer 另按根 `recall-compacted-history` 合同冻结系统 `recall` 及可选 `purpose="recall"`/`recallFor`/`recallRequestRef` 内部记录，启用延迟发现的 answer 另按根 `discover-deferred-tools` 合同冻结系统 `search_tools` 及 `discoverableTools`/`admittedTools` 内部记录，启用按需技能发现的 answer 另按根 `discover-and-load-skills` 合同冻结系统 `search_skills`/`load_skill` 及 `skillDisclosure`/`catalogSkills` 内部记录、description 非空、`parameters` 是 `type:"object"` 的 schema、`sources` 非空且唯一、`Replay` 缺省 `Unsafe`)、`workflow_channel.rs` 的 `define_workflow_channel`(至少一个命名配置、配置名唯一合法、每配置 `provider/model` 与 `sampling.maxOutputTokens` `invalid-sampling`、`end` 候选必须是 `type:"object"`、调查限额 `invalid-limits`)、`loop_channel.rs` 的 `define_loop_channel`(`interval_ms` 为正安全整数,轮限额 `timeout_ms`/`max_model_calls`/`max_tool_calls`)与 `delegation.rs` 的 `define_delegation`(`max_generation` 非负、`max_children` 为正、每 target 必须带 `end` schema,形状错误 `invalid-delegation`;workflow 的委派声明 SHALL 复用同一份规则而不是复制目标形状规则)SHALL 只在构造期拒绝。`provider.rs` 的 `validate_provider` SHALL 校验并返回独立副本(id 非空且不含 `/` → `invalid-provider-id`、`type` 只接受 `chat-completions` → `unsupported-provider`、URL 无用户信息与查询、模型 id 去重、限额为正整数),`split_model` 按首个斜线拆目录身份,`safe_integer` 是限额与计量共用的安全整数判据。`server/agent_server.rs` 的 `catalog`/`bindings`/`bind` SHALL 在装配期把这些声明解析成 `Binding`:`providers` 重复 id → `invalid-provider-id`,channel 名重复 → `invalid-channel-id`,未知 provider → `unknown-provider`/400,未知 model → `invalid-model`/400,channel 或命名配置声明的未注册工具名 → `invalid-channel`/400;绑定随 session 持有,执行期不重查声明。generation 结构上无法声明工具,loop 结构上无法声明排队、插入、打断与手动压缩。

Rust 的 S6 工具并发声明 SHALL 由 `definitions/interactive_channel.rs`、`workflow_channel.rs` 与 `loop_channel.rs` 接纳并校验为可选 `max_concurrent_tools`；`provider.rs::valid_max_concurrent_tools` 拒绝 0 与大于 `SAFE_INTEGER` 的值，`Channel::max_concurrent_tools()` 对这三种 kind 返回有效上限（未声明为1），generation 返回 `None` 且无此声明字段。loop 经 `Channel::flow()` 投影 SHALL 保留原并发上限。`server/agent_server.rs` SHALL 在首次 session 初始化记录中将有效值保存在 `limits.maxConcurrentTools`，冷开时从该原 session 快照恢复到绑定的 channel，不采用同名 channel 的新部署值；早于该字段的快照按串行默认1恢复。该值只随既有 session 快照保存，不另设状态副本。

#### Scenario: 装配期出现未注册名
- **WHEN** channel、workflow/loop 命名配置或 delegation target 声明了 server 未注册的工具名
- **THEN** `AgentServer::create` 以 `invalid-channel`/400 失败,不创建数据卷内任何 session 文件,也不留下半解析的绑定表

#### Scenario: 相同 wire 的不同目录 key
- **WHEN** 两个目录项声明相同 `wireModelId`,channel 或命名配置分别绑定这两个 `provider/model` key
- **THEN** `core/model/request.rs` 冻结的记录里 `model` 保留各自完整 key、payload 使用该目录项的 wire,互不替代

### Requirement: skills 私有快照

`definitions/configuration.rs` 的 `capture_knowledge` SHALL 只保留宿主目录和 `ids` 是否省略,声明期不读目录。`server/agent_server.rs` 的新 session 初始化 SHALL 调用 `session/skills.rs` 扫描一次:不跟随符号链接,根目录上的普通 `SKILL.md`、非文件或非 UTF-8 正文拒绝 `invalid-configuration`,省略 `ids` 时公开目录为发现到的全部 id,指定 `ids` 时缺一不可且不扩入未声明 id。正文 SHALL 写入 journal 旁的 `<sessionId>.skills`,不进入 session 记录、公开 configuration、活动或观察流。`open`/`recover`/`rebind` SHALL 只读取该快照。接纳提交前(`session/selection.rs`,提交锁外)、`core/model/skill_text.rs` 的 `outbound` 在实际发送前、`response` 与 `authorize_preview` 在读取衍生成果时 SHALL 按当前 `read` 检查该输入已选的 `skill:<id>`;未选中的不检查。PUT 仍只检查本次显式层选中项。发送时从快照把正文附在协议 payload 的消息副本上,冻结 request 的 messages 不保存正文。上下文估算 SHALL 使用与发送相同的技能投影。恢复继续使用会话快照与冻结的窗口预算，遵循根 [完整上下文预算](../../../../openspec/specs/tool-conversations/spec.md)。

#### Scenario: 新 session 扫描一次
- **WHEN** 宿主声明了 skills 目录并创建 session
- **THEN** 目录只在这次初始化读取;之后 `open`/`recover`/`rebind` 即使目录被移走,仍使用 `<sessionId>.skills` 里的正文

### Requirement: 请求冻结与单次 attempt 的落点

> 来源:旧 native-runtime「模型 attempt 的单一工作类型」;改写(新树 attempt 是 `serde_json::Value` 构造而非 typed struct/enum,没有 usage 逐字段确认、重试与预算检查;pending 登记是本树新增事实)。

`core/model/request.rs` SHALL 以 `Sampling { model, max_output_tokens, entry, provider }` 表达一次请求的采样身份,`build_request` 冻结 `{model, wireModel, maxOutputTokens, messages, frozenAt}`,并在 `specs` 非空时追加冻结 `tools`:`maxOutputTokens` 取声明采样与目录模型上限的较小值(采样声明不能抬高模型上限),`wireModel` 缺省回落目录项 `id`,messages 与 specs SHALL 经 `util/json_copy.rs` 的 `clone` 深拷贝,使记录不随宿主后续 JSON 变化。workflow 与 loop 的直接请求和调查 SHALL 从自己的命名配置和已接纳输入解析 `Sampling`，按根 [model-catalog](../../../../openspec/specs/model-catalog/spec.md) 使用选中目录项对应的 Provider 和凭证引用。恢复 SHALL 比对冻结请求的私有指纹。`core/model/attempt.rs` 的 `run_attempt` SHALL 只以冻结 payload 经注入协议发送恰好一次,取最后一个 `result` 事件,delta/usage 事件被消费但不投影;`text` 非字符串或 `stop` 不在 `stop|tools|length` 词表内 SHALL 归为 `invalid-stream`。已声明期限 SHALL 以 `tokio::time::timeout(remaining(deadline), attempt)` 约束等待,到期停止消费(流被 drop,远端连接随之关闭)并以 `deadline` 结算。每次派发前 SHALL 以 `pending_attempt()` 登记 `{number:1,status:"pending",startedAt}`,终态在同一日志 id 下补全(`session/stop.rs` 的 `record_attempt` 守卫使已收尾输入同时拒绝登记与补全);被取消或关闭放弃的 pending SHALL 以 `stopped_unknown_attempt` 记 `stop-unknown`。`core/execution.rs` SHALL 在服务侧失败与到期竞争时按 `expiry_first` 让期限优先于撤权与授权不明,并在派发前再查一次期限。

`records/attempt.rs::select_attempts(records, order)` SHALL 从同一固定快照的 `&BTreeMap<String, Value>` 与物理首插序 `&[String]` 借用并裁决权威 attempt 身份，供停止收尾与调查额度共用，不依赖 Journal 或 Session；原键、number 与完整 value 保留，suffix 替换保持逻辑身份首次出现的位置。该实现落点服务根 [usage-statistics 的唯一 attempt 事实](../../../../openspec/specs/usage-statistics/spec.md#requirement-原-attempt-是唯一统计事实)，不新增 usage 查询能力。

#### Scenario: 采样上限与目录上限
- **WHEN** channel 或命名配置声明的 `max_output_tokens` 高于或低于目录项上限
- **THEN** 冻结请求取两者较小值;未声明时取目录上限,请求记录里不出现 `tools` 键除非本次确有工具面

#### Scenario: 派发中途崩溃
- **WHEN** 协议已发送但进程在结果落地前退出
- **THEN** 日志留下该 attempt 的 `pending` 事实而非不可见的模型调用,重启后由显式恢复收尾该输入

### Requirement: Chat Completions 适配的自有边界

> 来源:根[完整响应合同](../../../../openspec/specs/session-service/spec.md)与[F11 响应设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md)；Chat Completions 只负责端点 wire，完整逻辑结果采用与正文编码分别归 Session 和 storage，原生 watch 仍单列实施。

`ServerOptions.protocol` 缺省时，`core/model/attempt.rs` SHALL 把已选目录项传给 `llm/chat_completions.rs` 的内置流入口。注入协议继续调用 `Protocol::stream`。内置流每次 SHALL 在函数内构造 `reqwest::Client::builder().redirect(Policy::none()).build()`(不跟随重定向,不维护跨请求连接池,因此也没有需要归还的客户端所有权),按根 [model-catalog](../../../../openspec/specs/model-catalog/spec.md) 从 `endpoint.url` 或 `baseUrl` 组装 POST 地址并用 `Url` 编码查询参数。凭证 SHALL 每次只从本次请求的 `secret` 出发，按 `provider.auth` 生成一个认证头，不缓存或复用前一请求。响应 SHALL 要求成功状态、`content-type` 含 `text/event-stream`;非成功状态 SHALL 按 `response_error` 分类:`context_length_exceeded|context_overflow` → `context-overflow`、401/403 → `model-auth`、429 → `rate-limit`、≥500 → `transport`、其余 → `invalid-request`,其中 `rate-limit`/`transport` 标记可重试。流式解码 SHALL 把 `delta.content` 与 `delta.reasoning_content` 经 `append_block` 累积为有序 `text`/`reasoning` blocks(相邻同类合并、同帧正文先于推理),`result` 事件的 `text` 只含正文;`wire_input` SHALL 在回送历史时把 `blocks` 里的 `reasoning` 合成为 `assistant.reasoning_content`,tool/assistant 消息只投影 `callId`/`tool_calls` 等 wire 字段。正文、推理与工具参数文本的 UTF-8 字节 SHALL 受语义上限约束,传输层读取的原始字节 SHALL 另受传输上限约束,二者独立计量;公式与错误码见根 [输出正文与传输流各自有界](../../../../openspec/specs/session-service/spec.md)。未声明 `streamByteLimit` 时传输上限用该公式;声明值须为正整数且不超过 64 MiB,只替换传输上限,非法声明为 `invalid-model`(400)。单个 SSE 帧及其未完成残留超过 1 MiB 时以不可重试的 `model-stream-too-large` 结束,语义超限为不可重试的 `model-output-too-large`。usage SHALL 归一为安全整数分项,非法即 `invalid-usage`;工具增量 SHALL 按 index 累积。`estimate_input_tokens`（实际 wire 输入 UTF-8 字节数除以3向上取整）SHALL 是唯一输入估算入口，供 request 冻结预算、压缩派发、保留尾部预算及 `conversation_message` ask 派发前检查使用；消费方 SHALL 直接调用它，不得自算第二份只覆盖部分 wire 输入的估算（例如只数 `messages`、漏掉 `tools`）。`core/model/attempt.rs` SHALL 校验完整 ordered blocks，Session 在原成功 attempt 批保存 request.result，storage 的私有 codec 维护 canonical 正文与引用；消息生产者、下一轮历史身份与 watch 预览的实际接线沿 [F11 tasks](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/tasks.md)分别验收，不凭 adapter 有回送分支宣称整链完成。

#### Scenario: 注入协议替换 wire
- **WHEN** 宿主以 fake `Protocol` 装配并运行 generation、工具或 workflow 流程
- **THEN** 装配、执行与恢复全程不触达 `reqwest`;只有实际使用默认 Chat Completions 发送时才发生网络连接

#### Scenario: 单帧同时包含正文与推理
- **WHEN** provider 在同一 delta 里同时带 `content` 与 `reasoning_content`
- **THEN** text block 先于 reasoning block 进入 `blocks`,相邻同类片段合并,`result.text` 只含正文,后续请求回送时推理以 `reasoning_content` 形态出现

### Requirement: 工具执行链的单一落点与固定顺序

> 来源:旧 native-runtime「Rust conversation 工具选择与配置身份」+「调查的本机结束工具与引用候选」+「本机与 MCP 工具统一执行事实」的相关实现约束;改写(新树没有 conversation `configurationKey`/`ToolContext.generation` 字段、没有 MCP adapter、没有 `attempts` 计数)。

`core/tool/registry.rs` SHALL 承担注册与 schema 投影:`build_registry` 按名唯一登记 server 级工具(重复 `invalid-tool`),`channel_tools` 把 channel/命名配置/target 的名字列表与注册求交(未注册名 `invalid-channel`),`request_specs(tools, end, system)` 交回本次请求的冻结工具面——用户工具 + `system` 携带的场景注入项,并在确有用户工具、系统工具或 `end` 合同时追加 `read_artifact::spec()`。只有显式结束合同才加入 `end` schema。主轮按未启用工具配对拒绝该名称；三者都没有时交回空列表(模型伪调 → `unexpected-tool-call`)。`core/tool/batch.rs` 的 `run_batch` SHALL 先判 `max_tool_calls`(`over_limit` 在提交任何新事实前判定,超出 → `tool-limit`),再 `receipt::commit_assistant` 把模型 toolCalls 事实入史,然后缺省按模型顺序**串行**执行,宿主显式上限大于1时转交 `parallel.rs` 按根工具合同分组;`end` 与其他调用同批 → 整批 `invalid-batch` 不派发,单独成批走 `run_end`。一次用户调用的链路 SHALL 固定为:`arguments::prepare`(JSON 解析 → schema 校验 → 可选 `parse` → 再校验,任一失败即 `invalid-arguments` 且不派发;校验子集是 `type/required/properties/items/enum`)→ 派发前上限复查 → `receipt::open_running`(把原文与 prepared 快照持久为 running,已闭合的 call 不改回)→ `dispatch::authorize`(三态;宿主看到的 `tool` 是 **prepared 值**,与执行同一份)→ `dispatch_allowed`(授权返回后复查 `input_settled`)→ `(definition.execute)(context)` 与协作取消 `select!` → `evidence::shape` → `projection::project` → `receipt::commit` 同批配对 call 终态与 tool 回执。`dispatch::tool_context` SHALL 只交回纯事实对象(`callRef`/`name`/`arguments`/`sessionId`/`channel`/`conversationId`/`turnId`/`requestId`/`principal`),不含信号或期限扩展点——停止与期限由执行层闭包持有。`core/tool/read_artifact.rs` 与 `core/tool/end.rs` SHALL 是系统工具的唯一实现:`read_artifact` 的 limit 取 `1..=READ_LIMIT`(8192),引用解析覆盖本对话已提交或本批先行调用拥有的引用，`p1.` 亦可凭当前分支、同一输入树内本对话已消费的显式交接定位最初生产者，按其冻结 `sources` 与具体 `prepared` 复核两道读门,分片对齐 UTF-8 字符边界、装不下完整字符即 `invalid-arguments`(不产生空页)。

#### Scenario: 模型调用冻结面之外的工具
- **WHEN** 模型在无工具请求中返回 toolCalls,或在冻结面内伪造未提供工具名
- **THEN** 无工具面按 `unexpected-tool-call` 收束该 turn,冻结面内的未知名按单调用 `tool-not-allowed` 回执落地并带 `conversation-tools` details,均不派发

#### Scenario: 解析失败停在授权之前
- **WHEN** 模型给出的 arguments 无法通过 schema 或宿主 `parse` 抛错
- **THEN** 该 call 记 `failed`/`invalid-arguments`,回执与 call 记录带同一 `arguments` details,宿主既不收到授权问询也不被调用 `execute`

### Requirement: 参数与证据的唯一持久副本走内容寻址 artifact

> 来源:旧 native-runtime「Rust Journal 响应正文编码可逆」的引用化思想 +「工具参数唯一持久事实」的本语言落点;改写(新树没有 responseRef/descriptor、没有逐形状省略正文的规则,只有参数/快照/证据三类引用)。

`core/tool/receipt.rs` SHALL 以 `ARGUMENTS_INLINE_LIMIT`(64 KiB)决定引用化:`reference_arguments` 把超大的模型原文替换为 `{"argumentsRef": sha256, "bytes": N}` 标记串并写全文,`reference_prepared` 对 prepared 快照同形(`preparedRef`);assistant 消息、call 记录与 attempt 事实因此共用同一份全文。`ARGUMENTS_MAX_BYTES`(1 MiB)SHALL 在派发前分别复查原文(`batch.rs` 的 `oversized`)与 prepared(`over_stored_limit`),超出即以 `not-executed`/`tool-arguments-too-large` 收束该调用,不写超限文件、不发生外部动作。`core/tool/evidence.rs` SHALL 以 `INLINE_LIMIT`(8192 字节)决定 execute 返回值内联 `{value}` 或写 `<sessionId>.artifacts/<sha256>.json` 记 `{artifactRef, bytes}`;目录由 `artifacts_dir(journal.path())` 从日志路径派生并由 `Session::artifacts_dir()` 暴露,写入按 sha256 幂等,读取按 sha256 复核,缺失或损坏 → `artifact-not-found`/503。`materialize` SHALL 把仍是内联的值物化成 artifact，新版截断成功回执在 `call:` 同批写入可选 `continuation:{p1,kind,bytes,digest}` 并发布两行 `p1.` 续读标记（旧 `[truncated; artifactRef=...]` 仍可读）；`PROJECTION_LIMIT` 同为 8192,切点 SHALL 回退到字符边界。单行 1 MiB 上限由 `storage/journal.rs` 的 `record-too-large`/413 兜住,与 `tool-arguments-too-large` 是同一预算的两侧:前者保护日志行,后者保护派发前的外部动作。

#### Scenario: 超大参数只存一份
- **WHEN** 模型给出序列化后 490 KiB 的 rawArguments
- **THEN** assistant 消息、call 记录与快照都只含同一 `argumentsRef` 标记,artifact 中一份全文,`read_artifact` 可分片读回

#### Scenario: 超过派发上限的参数
- **WHEN** 原文或 parse 后的 prepared 序列化超过 1 MiB
- **THEN** 该调用 `not-executed`/`tool-arguments-too-large`,不写参数文件、不调用宿主 `execute`,同批其余调用照常推进

### Requirement: 记录解释层是纯函数,校验点在冷重放

> 来源:旧 native-runtime「不可变共享记录快照」中"记录规则与冷重建等价"的部分 +「Rust 持久 turn 输入身份唯一」的身份核对;改写(新树没有 Records/Arc 快照、写集校验与逐批独立冷重建;记录语义集中在 `src/records/`)。

`src/records/` SHALL 是无 I/O、无 async、不持运行态的解释层,只回答"这些已提交字节意味着什么":`checkpoint.rs` 定 workflow/loop 检查点的日志键 `workflow`、调查记录 id `conversation:investigation:[<scope>:]<key>`、稳定 key 形状、revision helper(`initial_record`/`with_saved`/`with_investigation`/`with_investigations`/`with_request`)与 `checked`;`loop.rs` 定调度日志键 `loop`、保留 requestId 前缀 `loop-`、轮次登记/收尾/受阻 helper 与 `checked`;`timeline/checked.rs` 定 `checked_timeline`;`binding.rs`/`queue.rs`/`schedule.rs`/`turn.rs` 是空占位,其规则当前由 `core/conversation/main.rs`(conversation 与 turn 记录形状)和 `session/state.rs`(投影与状态词汇)承担,本层不复制第二份。校验 SHALL 只在收养已提交事实处发生:`session/handle.rs` 的 `restore` 经 `adopt_stop`/`adopt_inputs` 检查 `session` 记录的 `createdAt`、input 身份与状态词表(`valid_record`)、`call:<callRef>` 的身份一致/`status` 在 `CALL_STATUSES` 内/`turnId` 存在,interactive 另要求每条 input 有对应 turn;`session/workflow.rs` 的 `adopt` 经 `checkpoint::checked`,`session/loop.rs` 的 `adopt` 经 `schedule::checked`。任何偏离 SHALL 以 `corrupt-session`/503 拒绝且不修改日志;写入路径构造记录时由 helper 自身守形状。已提交事实的镜像与提交归 `session/`,记录关系校验归 `records/`,物理追加归 `storage/`,三层不互相越界。

#### Scenario: 同一批记录重放两次
- **WHEN** 对同一份已提交记录分别经 `Session::restore` 与直接调用相应 `checked*` 校验
- **THEN** 两者给出同一记录投影与同一判定,数据卷内没有新增索引文件,也没有被原地改写的记录

#### Scenario: 畸形记录不被降级
- **WHEN** 日志里的 call 记录 status 在词表外、缺 `turnId`,或 input 的 `requestId` 与日志键不符
- **THEN** 打开以 `corrupt-session`/503 拒绝,不跳过该条、不以"最终记录表看起来完整"掩盖中间偏离

### Requirement: 闭合 step 解释只消费固定快照事实

> 来源:[S4 闭合设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s4-closure.md)与根 [tool-conversations 的工具边界压缩](../../../../openspec/specs/tool-conversations/spec.md);本条只规定 Rust 的 records 落点与输入形态。

`src/records/closure.rs::closed_step_ends(records: &BTreeMap<String, Value>, order: &[String], conversation_key: &str, messages: &[Value]) -> Result<Vec<u64>>` SHALL 是无 I/O、无 async、不依赖 Session/core 的内部纯函数。调用方 SHALL 交付同一固定分支快照的记录版本、记录 id 物理首插序与已校验且按物理 index 排序的原始消息;BTreeMap 字典序 SHALL NOT 代替 `order`。解释器 SHALL 沿首插序按同 owner.conversationKey、同 turn 的最近 answer 关联随后 `message:<conversationId>:<index>` assistant,summary/ask 与其它 owner 不覆盖该关联;一次 `replaces` 直接归回原请求族,没有 assistant 不产生 step。attempt SHALL 按真实 `attempt:<reference>:<number>` 日志键归请求族,族内任一 pending 阻挡该 step,后 step 或其它 conversation 的 pending 不重开早 step。工具 SHALL 按同 turn + callRef 配对,并核对回执 callId 与原声明 id,错配或缺失 callId 为 `corrupt-session`/503。返回值 SHALL 只含第一个开放或无法归属 answer 的决策之前的闭合 step 物理排他结束下标:无工具为 assistant.index+1,有工具为最后配对回执.index+1,保留分支过滤产生的间隙。该结果 SHALL 仅存在于本次调用,不新增持久 step、闭合索引或状态 owner;预算、选区、授权与执行提交仍由各自消费方承担。

#### Scenario: 首插序与冷重放解释等价
- **WHEN** 同 turn 先提交字典序较大的 answer reference,再提交较小的 reference、其 attempt 与 assistant,之后在原 attempt 键补全终态并冷重开 Journal
- **THEN** 实时与冷重放都以首插序关联最近 answer,更新 attempt 不改变首插位置,两者得到相同物理结束下标

#### Scenario: 兄弟回执不进入所选快照
- **WHEN** 原路径 assistant 的回执只存在于兄弟后缀,解释器接收排除该后缀的固定 records/order/messages
- **THEN** 原 step 保持开放,实时与冷重放均没有越过它的切点

### Requirement: timeline 记录层为 safePoints 与 rewind 提供纯关系规则

> 来源:旧 native-runtime「不可变 timeline 与 Rust 控制参数」+「Arc 分块历史索引」;改写(新树没有 `Records`、`StateGuard::blocking`、分块共享索引或 HTTP 委托;`safePoints`、rewind 与 continuation 已接入,接纳与控制边界见对应条目)。

`records/timeline.rs` SHALL 声明四类记录的日志键前缀(`node:`/`branch:`/`point:`/`current`)与子模块:`node.rs`(`new_node` 出生即守 `parent.seq < seq`、`depth = parent.depth + 1`、根为 `seq>=1` 且 `depth = 1`;`node_record` 只流出 `nodeId`/`parent`/`seq`/`depth`)、`branch.rs`(`new_branch`/`with_head`/`freeze`/`new_point`/`new_current`、四类 `POINT_KINDS`、由 channel 与位置派生的 `point_kind`、作为排除条件入参的 `OpenWork` 与 `safe_point`)、`checked.rs`(`checked_timeline`:逐条形状加四组跨记录关系,产出 `TimelineIndex`;任何偏离 `corrupt-session`/503)与 `index.rs`(`chain` 根在前的祖先链、`visible` 一次读取可见的范围)。**分支归属的权威判据是祖先链各 node 的 `seq` 集合,`baseSeq`/`untilSeq` 只是粗界**;`visible` 记录同一反例(A1..A4 后从 A3 分叉出 B 再产生 B4:窗口 `[1, N+2]` 会错含 A4,集合 `{1,2,3,N+1,N+2}` 才排除它)。没写过时间线记录的 session SHALL 得到 `current == None` 与线性默认可见范围,不虚构 `main`;写过记录却缺 `current` SHALL 判损坏。已交付的读取面是 `session/read.rs` 的 `Session::safe_points(branch, cursor, limit)`:generation 与 loop 按 kind 拒绝 `unsupported-capability`/400(不是"是否已有分支记录"),未知 branch 是 `invalid-branch-id`/400,`limit` 取 `1..=200`(缺省 `core/surface::DEFAULT_LIMIT`)否则 `invalid-input`/400,一次调用 SHALL 在同一个锁内取 `checked_timeline` 结果、可见范围与 `journal.seq()` 快照,再由 `open_work_of` 从**已提交记录的当前值**(`input:`/`call:`/`attempt:`/`conversation:child:`/`inbox:`/`loop`)加 `closing` 派生 `OpenWork`,因此冷重放与实时追加得到同一组数;`blocked` 算未终结、`discarded` 不算,任何未闭合工作都不给出点。分页按路径根在前推进,同一 node 上的点按 `pointId` 有序。rewind 命令已由 `session/branch.rs` 接入上述构造与关系规则,目标 History 读取授权及最终提交锁约束见本规格「rewind 在锁外复核目标固定历史的读取权」;continuation 的接纳与恢复约束见对应条目。

#### Scenario: 冻结分支与迟到 head 移动
- **WHEN** 对一条已 `freeze` 的 branch 调用 `with_head`
- **THEN** 交回 `invalid-change`/400 的拒绝且原记录值不变;旧路径记录仍可被 `chain`/`visible` 读出

#### Scenario: 有未闭合工作时不给出安全点
- **WHEN** 同一快照上存在 `running` 调用、`pending` attempt、`queued` 或 `blocked` 输入、`working` child、`pending` 收件、活动 loop 轮,或 `closing` 已置位
- **THEN** `open_work_of` 抬高对应计数,`safe_point` 对该路径返回 `None`,读侧交回空 items 而不是降级成"没有分支能力"

### Requirement: 普通输入在最终提交锁内固定分支归属

> 来源：[S3 接线设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s3-integration.md)与根 [timeline-branches](../../../../openspec/specs/timeline-branches/spec.md) 的普通输入接纳合同。

`Session::submit(request_id, content)` SHALL 保持默认 current 入口，`Session::submit_on_branch(request_id, content, branch_id)` SHALL 提供显式分支入口；两者 SHALL 委托 `session/admission.rs` 的同一接纳路径。该路径 SHALL 在最终 `SessionState` 提交锁内先按 `requestId` clone 已有 `Submission` 的 Arc，释放锁检查当前 read 权后交付原句柄；新 ID 才校验输入及目标：默认形式捕获此锁内 current；显式空 branch id 为 `invalid-branch-id`/400，与 current 不同为 `stale-branch`/409。任何校验、branch 资格或容量错误 SHALL 在 append、投影 apply、句柄登记与执行派发之前返回。定位 current、判资格、检查队列容量、组批、`append`、`apply` 与登记 Submission SHALL 在同一次锁持有内完成；`start` SHALL 在成功 append、apply、登记并释放锁之后调用。

interactive 与 workflow 的普通输入记录 SHALL 在接纳批中持久化当时的 `branchId`；interactive 队列提升 SHALL 保留原记录中的 `branchId`。workflow 普通 content 只可用于初始分支的首个 admission：由时间线派生验证其 `baseHead` 指向无 parent 的 root node 且 `createdSeq == root.seq`，不得依赖 branch ID 字面值。rewind 创建的分支提交普通 content SHALL 以 `invalid-input`/400 拒绝，且不得调用 `initial`；初始分支已有首条输入时，其他新 requestId 仍遵守 `input-limit`/409。generation 与 loop 的默认接纳行为 SHALL 保持，显式 branch 入口 SHALL 返回 `unsupported-capability`/400。

#### Scenario: 跨分支重试已接纳 request
- **WHEN** 某 requestId 已在分支 A 接纳，之后 current 已切换到 B，调用方用同一 requestId 点名 A 或 B 重试
- **THEN** 返回原 `Submission`，不追加日志、不校验新分支、不重新派发

#### Scenario: stale 或空 branch 在提交前拒绝
- **WHEN** 新 requestId 显式点名空 branch，或点名非 current 的旧 branch
- **THEN** 分别返回 `invalid-branch-id`/400 或 `stale-branch`/409，journal 与执行派发保持不变

#### Scenario: workflow rewind branch 不接受普通正文
- **WHEN** workflow 初始输入完成后 rewind 到新分支，并向该分支提交新的普通 content
- **THEN** 返回 `invalid-input`/400，不调用 workflow `initial`、不改 journal；workflow continuation 不由此入口隐式实现

### Requirement: 取消在宿主授权前捕获目标分支并在停止提交锁内复核

> 来源：[S3 控制接线设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s3-integration.md#续行与控制的后续接线边界)与根 [timeline-branches](../../../../openspec/specs/timeline-branches/spec.md) 的取消合同；本条只规定 `cancel`/`cancel_turn` 的 Rust 落点，组合打断的 branch 接线见后续独立条款。

`session/stop.rs` 的公开 `CancelOptions<'a>` SHALL 以 `branch_id: Option<&'a str>` 借用目标并保持 `Clone + Copy + Default`，其函数参数 SHALL 使用 `CancelOptions<'_>`，crate 根沿原名字重导出。interactive/workflow 的取消入口 SHALL 在宿主 cancel 授权之前锁内捕获显式非空 branch 或已提交 current，释放状态锁后仅做原一次 cancel 授权。私有目标选择 SHALL 只读取捕获 branch 自己接纳的 inputs；原 `turn_target` SHALL 继续按主 input 的 turnId 绑定解析，排除 child/调查。

会话级目标解析 SHALL 核对 captured branch 仍 current；开放目标进入原 `commit_stop` 时 SHALL 在与 `stage_stop`/`apply_stop` 相同的最终锁内再次复核，不以授权后一次比较替代提交检查。精确 turn 的 input branch SHALL 与捕获目标匹配，已终结目标的原回执 SHALL 在该同一归属成立且当前 cancel 权允许时只读返回，包括冻结 branch。generation/loop 默认入口 SHALL 不在授权前增加状态锁竞争；显式 branch 为 `unsupported-capability`。原停止批、`abandon` 的 join→`record_stop_unknown`→pump 顺序与 loop 的最终调度锁竞争 SHALL 保持，不引入取消状态、epoch 或额外授权。

#### Scenario: 宿主授权等待时切换分支
- **WHEN** 默认取消已捕获 A 并进入 cancel 授权回调，另一线程 rewind 后接纳 B 的输入
- **THEN** 原调用返回 `stale-branch`，不追加停止批、不停止 B；授权回调可重入公开只读入口

#### Scenario: 精确冻结终态与空新分支
- **WHEN** A 主 turn 已终结后 current 切到 B，显式 A+turnA 重试取消，或默认取消空 B
- **THEN** 前者在当前 cancel 权成立时零追加返回原回执；后者为 `nothing-to-cancel`，不取祖先终态；B+turnA 与 child/调查/未知 turn 保持原无目标错误

### Requirement: 组合打断沿原停止批绑定操作开始时的分支

> 来源：[S3 控制接线设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s3-integration.md#续行与控制的后续接线边界)与根 [session-service 的事务化打断合同](../../../../openspec/specs/session-service/spec.md#requirement-事务化打断并发送)；本条规定 Rust 的锁、调用与组批落点。

`Session::interrupt_and_send(self: &Arc<Self>, request_id, content, options: CancelOptions<'_>, turn)` SHALL 保留唯一组合入口。授权前 SHALL 在短锁内按 requestId 判定是否已有输入，仅新 ID 经同模块的分支捕获 helper 固定显式目标或 current；旧 ID 不校验本次 branch/content/turn/kind。原 `check("cancel")` SHALL 每次在锁外执行；授权回调可重入接纳同 ID，因此授权后 SHALL 在最终 SessionState 锁内重新查原 Arc，命中后释放 guard，再经 `check("read")` 交付。拒绝或无法确认任一所需授权时 SHALL 不交付旧句柄、不追加或重复停止。

新 ID SHALL 在最终锁内用 `require_cancel_branch` 核对 captured branch 仍 current；默认目标只选该 branch 自己接纳的 inputs，精确 interactive turn SHALL 经 `turn_target` 解析且其主 input 的 branchId 等于 captured target，归属不符或未知保持 `nothing-to-cancel`。开放目标 SHALL 在该同一次锁持有内完成容量判定（preserve 校验原队列，discard 沿原路径清队列）、`admission_on_branch(..., active=false)`、原 `stage_stop` 合批、`apply_stop` 的单次 append/apply 与新 Submission 登记；新 input 持久 captured branchId，以 `keep` 排除同批丢弃。提交前 SHALL 不释放锁、不 await 或调用宿主授权，提交后 SHALL 复用原 `abandon` 的 finish/cancel/join→record_stop_unknown→pump，不另建停止机制或状态。

没有默认目标或目标无开放 turn（包括精确已终结 turn）时 SHALL 释放状态锁后经 `submit_on_branch(..., captured_target)` 纯新接纳，不重新捕获 current，不适用 cancel 的冻结精确终态只读例外。workflow fork 普通 content SHALL 沿原接纳返回 `invalid-input`，不得伪作 continuation；generation/loop 显式 branch SHALL 为 `unsupported-capability`，默认形式 SHALL 保持原 submit 退化及 input-limit 行为。

#### Scenario: 旧 requestId 在 B 上携带坏参数
- **WHEN** A 的 requestId 已接纳，current 为 B，本次重放带空/错误 branch、空正文或未知 turn
- **THEN** cancel 允许且当前 read 允许时返回同一原 Arc；read Deny/Unknown 不交付、不追加且不影响 B；授权回调重入 view 不因持有状态锁而阻塞

#### Scenario: 新 interrupt 的 cancel 授权期间切到 B
- **WHEN** 新 ID 默认捕获 A 后等待 cancel 授权，另一线程从已停稳 A rewind 并接纳 B
- **THEN** 外层最终锁内返回 stale-branch，零新批，不停止 B；目标未切换的开放场景中新 input 与 stop 同 JSONL 行，等待后新输入完成

### Requirement: 显式 workflow continuation 沿固定 checkpoint 接纳

> 来源:[S3 接线设计 §续行](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s3-integration.md#续行与控制的后续接线边界)与根 [workflow-channel](../../../../openspec/specs/workflow-channel/spec.md)；只规定本语言落点。

`Session::continue_workflow(self: &Arc<Self>, request_id: &str, branch_id: &str) -> Result<Arc<Submission>>` SHALL 薄转 `session/continuation.rs`。旧 requestId SHALL 在全 session 优先 clone 原 Arc，释放 state 锁再检查 read；新 ID 仅 Workflow 支持，loop/generation/interactive 为 unsupported-capability。定位 SHALL 核对真实 rewind receipt、current branch、head==baseHead 与本 branch 输入名额；捕获 `HistorySnapshot(branch, head=base)` 的 workflow 及按 journal 原物理 order 过滤的最后 input，不依赖 BTreeMap 字典序。继承调查的固定来源闭包 SHALL 使用所捕获 History 的 messages/authorize 在锁外授权。最终锁内 SHALL 复查完整定位、名额与 requestId，再将共享 `inbox::deliver(NextTurn)` 产出的候选批 append/apply、登记句柄，成功后锁外 start；不得调用 initial、重解析原正文或引入额外互斥、回滚、epoch。

input SHALL 保存原 content、本次 acceptedAt/admittedSeq、branchId 与 `continuation:{requestId:source,head:base}`；channel 声明 `timeout_ms` 时 SHALL 按本次接纳时刻写 `deadlineAt`（不继承原输入期限），未声明则不写该字段。checkpoint SHALL 保留原 state/saved/requests/investigations，另带 `util::new_ref` 产生的 36 字符 UUID scope；`checkpoint::scope_of` SHALL 优先显式 scope，再使用 loop round。继承 entry 的 conversationKey SHALL 保持原值，新调查才使用新 scope。`Session::adopt_inputs` SHALL 仅把 current workflow branch 已接纳的未终态输入登记恢复，保留全部旧输入句柄和终态。

`WorkflowContext` SHALL 通过 Session 的最小 port 读取当前输入树或 continuation 固定 head 前缀内的原 call+turn，归属校验先于授权；继承原 request/turn/callRef 不转归新 submission，兄弟后缀为 invalid-workflow-call。实际读取 SHALL 按原 prepared 参数与 sources 当前 read 授权，preparedRef 还原原值；采用已缓存调查候选前 SHALL 按其原 conversationKey 复核实际 History。调查 model/tool 预算 SHALL 经冻结 request owner 的 submissionId/conversationKey/turnId 归组，累计同输入同 scoped 稳定调查历次 answer attempt 与 call，包含关闭前 pending/stop-unknown，排除祖先、其他稳定 key、ask 和 child；恢复新建 turn SHALL 不刷新额度。

#### Scenario: 授权重入期间切 branch 或接纳竞争输入
- **WHEN** 宿主 read 回调重入 session 切换 current，或抢先占据同 branch 的输入名额
- **THEN** 最终提交拒绝 stale-branch 或 input-limit，外层候选不追加、不发布、不登记句柄

#### Scenario: 关闭后的冷恢复保留原调查额度
- **WHEN** B 的调查在一次 model pending 后关闭，或 fetch 已成功且下一 model pending 后关闭
- **THEN** maxModelCalls=1 阻止再次模型派发；maxToolCalls=1 阻止新 turn 额外执行 end；scope/acceptedAt、旧输入结果保持不变

### Requirement: 固定分支 History 由 session 捕获并交付

> 来源:[S3 接线设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s3-integration.md)与根 [timeline-branches](../../../../openspec/specs/timeline-branches/spec.md) 的路径固定读取合同。

`src/session/history.rs` SHALL 承担 `Session::messages(MessageQuery)` 与主 conversation/child/调查的实际模型历史读取；`MessageQuery` 从 crate 根导出，仅承载 `branch_id/head/cursor/limit/until_commit` 可缺省字段。History SHALL 在同一 `SessionState` 锁内从 `checked_timeline`/`visible` 取得祖先 seq 集合，再调用 `Journal::snapshot` 固定每 id 版本与物理上界，锁外经既有授权入口复核当前 read 权。`src/core/context/messages.rs::project_history` SHALL 只投影目标 conversation 的记录并保留真实物理 index；全日志消息连续性仍由 `conversation::read_messages` 校验，分支过滤造成的稀疏下标合法。公开页 SHALL 交付 `{messages,nextCursor,branchId,head,untilCommit}`；cursor 编码为本语言内部细节，绑定 channel/session/读取种类/conversation/branch/head/until/下一物理 index，不引入 registry、签名或整数兼容入口；纯 `message_page` 继续接收数值下标。

授权 SHALL 只沿所选消息 callRef 与协调工具的实际冻结请求/回执引用展开，以原 prepared 参数与工具声明来源调用既有 `dispatch::authorize("read", ...)`，包括无 evidence 的失败调用与 artifact 中的 prepared。child 物理定位后 SHALL 再核对同 snapshot 可达性，已知兄弟 childId 不使其历史可读。已有冻结 payload SHALL 保留原值；本项不新增压缩候选、采用提交或摘要替换块运行时。

#### Scenario: 分叉后读取页与实际模型使用同一历史
- **WHEN** A1..A4 完成后从 A3 rewind 到 B，并显式接纳 B4
- **THEN** B 的公开页及实际请求都只含 A3 前缀与 B4，B4 的物理 index 晚于 A4；显式 A 仍读原历史，旧 cursor 冷开后保持原 branch/head/until

#### Scenario: 撤权只影响所选路径的实际来源
- **WHEN** 只有 A4 的工具资源撤权，或共享前缀的 prepared 资源改为 Deny/Unknown
- **THEN** 前者不阻 B；后者使读取明确拒绝，执行拒绝或 blocked，不删掉必需事实后派发模型

### Requirement: rewind 在锁外复核目标固定历史的读取权

> 来源:[S3 rewind 目标授权接线](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s3-integration.md#rewind-目标授权接线)与根 [timeline-branches](../../../../openspec/specs/timeline-branches/spec.md);只规定本语言的捕获与提交落点。

`session/branch.rs::rewind` SHALL 保持 kind 校验及原 `check("rewind")` 位置,在两者之间以私有身份校验落实根 [timeline-branches「分叉的持久原子性与幂等」](../../../../openspec/specs/timeline-branches/spec.md#requirement-分叉的持久原子性与幂等) 的 operationId 格式与错误合同;不得借用含正文校验的 `validate_input` 或依赖 `rewind:` 日志键前缀约束公开身份范围。短 `SessionState` 锁内 SHALL checked 完整 timeline、检查既有 operationId 换参冲突并定位 point,选择真实祖先链包含该 node 的已提交 branch（优先可达 current）,调用既有 `HistorySnapshot::capture(MessageQuery {branch_id, head:point.node_id, until_commit:journal.seq(), ..})`。不得以连续 seq 窗口、当前最新 head 或整卷来源替代目标固定历史。

授权 SHALL 在状态锁外复用 `HistorySnapshot::messages/authorize`:interactive 为 `Target::Main`;workflow 从该 snapshot 的 checked checkpoint 取已采用 investigations 的原 conversationKey,逐个使用 `Target::Investigation`。零调查仍 SHALL 检查当前 session.read。继承身份、原 prepared 与 sources SHALL 保持;截点后的 A4 不进入闭包。同参 operationId 重试 SHALL 通过当前 rewind/read/原资源权限后才交付原 receipt,不把后来 current 当作原结果。Deny/Unknown SHALL 沿既有 forbidden/authorization-unavailable 返回,不 append、不建 input、不派发。

最终提交 SHALL 重新取得原状态锁并 checked timeline,先复核 operationId（同参返回原 receipt、换参冲突）,再整体比较 expected branch/head 并检查当时 `open_work_of` 与 closing。不得拿捕获前索引提交。成功仍 SHALL 只沿原一次 physical append/apply 提交冻结 branch、新 branch、current、receipt 四条控制事实,不新建业务 node、授权状态或持久 metadata,`created` 交付字段语义保持。

#### Scenario: read 回调重入并允许另一线程提交
- **WHEN** read 回调重入 view 后等待,另一线程切换 branch 或接纳输入,或提交同一 operationId
- **THEN** 原调用最终按当前完整位置返回 stale-branch/rewind-busy,或按幂等返回原 receipt/rewind-id-conflict;不覆盖新 current,不再次切换

### Requirement: 压缩选区、候选校验与采用投影归 context

> 来源:[S4 接线设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s4-closure.md)。context 持有纯规则与固定版本投影,触发、摘要采样和原子采用归 execution,当前来源授权与版本捕获归 session History。

`core/context/compaction.rs` SHALL 是无 I/O、不 async 的规则层,落点与职责固定:`input_budget(W, O, H)` 交回 `B = W - O - H`(窗口与输出预留必须为正、余量必须仍为正,留不下输入的配置以 `invalid-limits` 拒绝)与 `fits(P, B)` 的严格小于判据;`closed_range(conversation_id, RangeInput)` SHALL 仅从 `closed_ends: &[u64]` 给出的物理排他结束位置选择最长合法前缀,闭合与工具配对由同快照的 records 解释器负责,不得再以 turn 终态阻止 running turn 的旧 step,保留尾部按 `llm/chat_completions.rs` 的 `estimate_input_tokens` 估算,滚动压缩从上一条记录起点继续且终点只往后延,没有合法切点返回 `None` 由调用方报自己的预算错误;`summary_references`/`summary_input` 把可引用集合限定为选区内的消息记录 id、turn id、调用引用与 provider 调用 id 加所属 conversation,摘要请求只装被替代的一段、指令取 `prompts/compaction.rs` 的 `summary_instructions()`(`include_str!` 资产规范化为单一形态);`check_summary` 交回 `Verdict::{Accepted, Refused(Refusal)}`,`Refusal` 词汇为 `not-stopped`/`tool-calls`/`structure`/`empty-section`/`unknown-reference`,五节须按顺序恰好齐备且正文非空、引用不越出选区。记录侧 SHALL 以 `COMPACTION_PREFIX`(`compaction:`)加被替代 request 为日志键(`compaction_key`),`new_compaction` 写闭合区间与摘要 request 引用,`adopted` 只允许为尚无 `replacement` 的记录补入一次字符串 replacement(已带者再采用 → `invalid-change`),`checked_compactions` 在重放时逐条校验必需字段齐备、无未知字段、日志键与 `source` 一致、`from < to`,并核对滚动记录同原点、终点严格后移,任何偏离 `corrupt-session`/503。压缩 SHALL NOT 修改前驱消息或删除原消息。`replacement_messages`/`project_messages`/`source_messages` SHALL 按原始物理范围及准备版本的 records 生成一个摘要块或还原原来源,核对 source/summary/replacement 请求关系与保存的 wire prefix/tail;滚动输入 SHALL 通过 `summary_input_for_range` 使用已采用块和新增覆盖原文,引用仍从完整原始范围重建。触发及采用的执行边界见 S4 约束;中断摘要的恢复续做由 S4 恢复要求覆盖;endpoint 超限后的自动压缩与可配置 headroom/keepRecent 不因此登记为已交付。

#### Scenario: 二次采用被拒而原记录保持
- **WHEN** 一个已带 `replacement` 的压缩记录再次进入 `adopted`
- **THEN** 交回 `invalid-change`,不产生新 revision;`checked_compactions` 重放仍按已写下的 replacement 建索引

#### Scenario: 候选不合格不进采用路径
- **WHEN** 摘要结果被截断、带工具调用、缺节、乱序、某节为空,或引用越出被替代区间
- **THEN** `check_summary` 返回对应的 `Refusal` 词表值,调用方丢弃候选并保留原上下文;`adopted` 与 `new_compaction` 都不被触达

### Requirement: loop 调度算术归 records,那一个定时器归 session

> 来源:新增(旧 native-runtime 没有规定 loop 定时器的本语言归属;新树把固定时点算术与唤醒分成两个所有者,该分工是 Rust 侧的可核对约束)。

`records/loop.rs` SHALL 是固定时点算术的唯一出处:`point`(锚点 + `index * interval_ms`)、`passed_point`(不超过给定时刻的最近已到点)、`next_after`(严格晚于给定时刻)、`later`(让 `nextAt` 只前进)、`request_id`(`"loop-" + 时点毫秒`,因此同一时点最多接纳一次)、轮次登记/收尾/受阻 helper(`first_record`/`admitted`/`settled`/`stopped`/`blocked`)、`holds_no_wait`(运行中、已停止、已受阻都不装唤醒)与 `schedule_status` 词汇。`session/loop.rs` SHALL 是那一个进程内定时器的唯一所有者:调度镜像在 `session/state.rs` 的 `apply` 里见到 `loop` 记录即 `rearm`,由 `super::r#loop::rearm` 经 `util/time.rs` 的 `call_later` 派生唤醒,`cancel_timer` 撤销;`fire` 在到点后重读当前时刻,迟到唤醒只取最近已到点、提前到达则重装,并走 `admit` 以定时身份接纳该轮;`stage_first` 把外部提交声称的保留前缀 `loop-` 判为 `invalid-request-id`/400。执行策略 `core/execution/loop/run.rs` 的 `run_loop` SHALL 委托 `run_workflow`,本层不持定时器、时点或停止决定。轮终态与它留下的调度 revision SHALL 落在同一批(`session/handle.rs` 的终态批带 `stop_changes`/`settle` 后的调度记录),因此单轮普通失败或到期只等下一个时点,不就地重试整个流程;`initial` 失败或授权不明保存 `loop.blocked` 且不在回调里重试。等待不占模型或工具名额(crate 本就没有名额池)。

#### Scenario: 时钟向前跨过多个时点
- **WHEN** 一次迟到的唤醒面对多个已到点
- **THEN** `passed_point` 只选出最近那一个并据此接纳一轮,其余已到点被跳过,未来仍只有一个待装唤醒

#### Scenario: 轮终态与调度 revision 同批
- **WHEN** 某个定时轮以失败或到期收尾
- **THEN** input 终态、未配对调用闭合与该轮留下的调度 revision 出现在同一 JSONL 行,读者不会看到"轮已收尾而调度仍指向它"的中间态

### Requirement: 委派载体、等待边与唤醒的实现形状

> 来源:旧 native-runtime「Tokio 父子 conversation 的原提交边界」+「Rust conversation 工具选择与配置身份」的 observe/wait 段;改写(新树没有 task-local conversation 身份、`ToolContext.generation`/`parent_conversation_id`、commit 通知订阅顺序约束、`attempts=1` 记账与 sourceCommit;载体改为显式 `Target`)。

委派 SHALL 由 `core/conversation/delegation/` 以显式载体推进,不依赖 task-local 或全局 current 指针:`session/state.rs` 的 `Target::{Main, Investigation(&str), Child(&str)}` 是工具批次的提交目标,每条对话按自己的记录 id 索引(调查是 `conversation:investigation:[r<轮序>:]<key>`,child 是 `conversation:child:<创建turn>:<key>`);`delegation/state.rs` 给出委派树的根(interactive 是主 conversation,workflow/loop 是每条调查)与统一 `Entry`。child SHALL 由独立 `tokio::spawn` 驱动任务执行完整工具链,其 turn、conversation 记录、系统前缀、开口材料与创建回执在同一批原子提交;`child.rs` 的 `creation_receipt` SHALL 带 `{wait:{conversationIds:[conversationId],wait:true}}` 指引。嵌套创建按**执行方 turn** 归属:child 驱动循环把执行者事实改写为自己的 `turnId`(`requestId` 保持原输入),因此 grandchild 的稳定 key、parent 链与"本 turn 直接 child"判定都锚在创建它的 conversation 上。四个系统工具 SHALL 由 `tools.rs` 的 `run_tool` 派发(execute 三态授权 → `conversation_create` 在授权返回后复查输入是否已收束 → 参数校验含未声明字段拒绝 → 按名分派),不借用宿主 `ToolHandler`。`specs.rs` SHALL 是四个 schema 与按 `max_generation` 裁剪工具面的唯一出处;`observe.rs` 的 `wait:true` SHALL 按序判定即时回执(有未消费消息 → `message`;任一目标已终结或无目标 → `completed`),否则先把原 call 持久接纳为 running(`receipt::open_running`),再由 `wait_graph::deadlock_target` 沿已提交事实派生的依赖边(未终结 child 的隐式父⇒子 join 边 + 各对话已接纳未解除的显式 observe 边)检测,候选可达调用方(含自身)即交回 `wait-deadlock`/400 与 `wait-cycle` details,不停止目标、不新建等待记录或等待任务。唤醒 SHALL 是纯通知后复查已提交事实:`session/handle.rs` 的 `watch::Sender<u64>` 计数加 `notify_waiters`,等待方经 `wait_graph::wait` 受原输入 `deadlineAt` 有界约束;`ready_to_finish` SHALL 在父对话成功提交前先消费已接纳消息,再等待本 turn 全部 child 终态。恢复 SHALL 只对挂起在已接纳 observe 等待上的对话从原 running ToolCall 续等(`observe.rs` 的 `resume`),其余中断点以 `result-unknown` 收束并级联后代。

#### Scenario: 并发互等与隐式 join
- **WHEN** 同树兄弟并发互等、形成多级等待环、caller 等待自身或祖先
- **THEN** 成环候选作为普通工具失败返回 `wait-deadlock` 与 cycle 详情;已有 message/终态按即时回执返回,不留陈旧等待边

#### Scenario: 目标已终结时 send 与 child 迟到的 end
- **WHEN** send 的目标 conversation 已收尾,或 child 已被停止/取消闭合后其 `end` 候选才到达
- **THEN** 前者以 `target-finished` 失败回执落地、不写收件事实;后者被 `commit_candidate`/完成提交的 active 与 working 守卫拒绝,不改写已收尾状态、不发布候选

### Requirement: workflow 公开句柄只在本次 advance 内有效

> 来源:旧 native-runtime「有界的公开工具事实读取」+「调查的本机结束工具与引用候选」的句柄边界。本条描述原 WorkflowContext 定点读取；F11 的公开 Session 事实页另由下文约束，二者不互换授权入口。

`core/execution/workflow/context.rs` 的 `WorkflowContext` SHALL 只属于它那一次 `advance` 调用:`run.rs` 每轮交出新句柄并在调用返回后 `close()`，置共享 invocation gate 的 closed。句柄持有原 `session`/`submission`/`record`、本 invocation 的短 Mutex gate（closed 与 active keys）及 `changed`/`stopped` 两个原子标记：宿主在 `advance` 返回后仍持有原句柄并调用时,提交、检查点与模型/工具派发都不发生;`changed` 未置位时该输入以 `workflow-no-progress` 失败;`stopped`(取消或关闭已生效)为真时不做任何收尾写入。`request` SHALL 先查 `Session::cached_request(key)` 交回已缓存正文而不采样,`investigate` SHALL 先查已完成条目交回原候选;两者都 SHALL 经 `stable_key` 校验 key 形状并按 `Session::workflow_configuration` 解析命名配置,配置名不在本 session 绑定内即 `invalid-workflow-call`/400(未声明的配置名不构造替代回调)。`save`/`finish` SHALL 经 `admissible()` 依次复查句柄有效、`expired(deadline_of(record))`(已过 → `deadline`)与当前 `check("execute")`(撤权 → `forbidden`),`finish` 的候选 SHALL 经声明的 `read_output` 校验后才成为交付结果。事实读取 SHALL 顺序为先核对归属、再发起带主体的授权:`owned_call` 经 Session port 要求 call 与 turn 同属本输入树，或二者是 continuation 固定 head 前缀中的原版本，不满足即 `invalid-workflow-call` 且**一次授权问询都不发起**;归属成立后 `authorize_read` 复用 `core/tool/dispatch.rs` 的 `authorize("read", ...)`,主体是该调用自己的 `name` 与原 prepared 值（preparedRef 按内容地址读回原值），来源由 `Session::declared_sources(name)` 按本 session 全部可派发工具面(channel 用户工具 + 每个 workflow/loop 命名配置 + 每个委派 target)解析,因为调查或 child 用的配置工具可能不在主 channel 声明里。`tool_facts` SHALL 交回 `{callRef, name, status, prepared}` 并在存在 `error` 时附 `{code, message}`;`read_tool_value` SHALL 先取 `evidence` 缺失即 `invalid-workflow-call`,再经 `core/tool/evidence.rs` 还原内联或 artifact 原值。直接请求的成功 attempt 与稳定 key 缓存 SHALL 经 `Session::commit_sample` 同批提交(分两批时一次崩溃会让已持久化的原结果被丢弃、同一 key 被重新采样)。观察流与公开工具值分片不在此条登记；公开 Session 事实页见下文独立落点。

#### Scenario: advance 返回后继续使用句柄
- **WHEN** 宿主在 `advance` 返回后仍持有原 `WorkflowContext` 并调用任一方法
- **THEN** 该调用以 `invalid-workflow-call` 拒绝,不提交检查点、不派发模型或工具、不发起授权

#### Scenario: 跨 submission 的 callRef
- **WHEN** 传入的 callRef 属于另一输入且不在显式 continuation 前缀中，或其原 call 与 turn 的输入身份不匹配
- **THEN** 立即 `invalid-workflow-call` 且零授权问询;宿主既看不到该调用的 prepared 参数,也探测不到"存在但无权"

### Requirement: 调查与 child 复用同一条工具链与同一提交目标

> 来源:旧 native-runtime「调查的本机结束工具与引用候选」+「Rust Journal 写集与完整重放等价」中"一条链路、一份事实"的约束;改写(新树没有纠正提交锁内子期限复核、写集校验与 history-base/compaction 来源等价校验;纠正反馈的实现落在调查策略内)。

workflow 调查与委派 child SHALL 复用 `core/tool/batch.rs` 的 `run_batch` 与 `Batch` 端口，其中 `end: Option<End>` 绑定调查与 child 的 schema 和完成动作，interactive 主轮使用 `None`,因此授权、prepared、证据、配对与异常收束只有一条实现;`core/execution/workflow/investigation.rs` 与 `core/conversation/delegation/child.rs` 只决定批次提交进哪条对话、以什么身份完成,不新建第二套执行链。调查 conversation SHALL 由 `records/checkpoint.rs` 的 `investigation_key(key, scope)` 寻址(loop 轮带 `r<轮序>` 命名空间,因此轮与轮的同名 key 是两条互不相干的对话),条目状态词汇是 `active|completed|failed`。成功 SHALL 只能来自按配置 `end` schema 校验的 standalone end 调用,候选 SHALL 写回检查点 `investigations[key]` 并与 conversation 记录、turn 闭合同批提交;配置未声明 `end` schema SHALL 在模型调用前以 `missing-end-schema`/400 拒绝。模型以普通文本停止时 SHALL 把原文与 `core/tool/end.rs` 的 `FEEDBACK` 反馈同批写入该调查历史后沿原循环继续,不据此判成功;声明了 `maxModelCalls` 的调查 SHALL 按同一 submission 与同一 scoped 稳定 conversationKey 的历次 answer attempt 计费（包含 pending/stop-unknown，不包括祖先、其他 key、ask 或 child），超出即 `model-limit`/400；tool 上限 SHALL 按同组历次 answer turn 的调用累计，恢复新 turn 不刷新两项额度。`commit_candidate` SHALL 拒绝改写非 `active` 的条目(停止或失败已收尾的调查不被迟到的 end 覆盖)。冷重放侧 SHALL 由 `session/handle.rs` 的 restore 收养检查点与仍为 `active` 的调查对话(能找回对话、turn 与配置名,否则 `corrupt-session`),空 session 没有检查点不算损坏;被打断的调查以 `result-unknown` 闭合后由 `advance` 从最后 revision 重建。

#### Scenario: 恢复到已提交 end 但检查点未推进
- **WHEN** end 证据、回执与调查终态已提交,父 `advance` 尚未保存下一 revision,进程重启
- **THEN** 重放按 conversation 记录键重建主动调查并复用已提交事实,不重新采样、不生成第二个候选

#### Scenario: 普通文本停止
- **WHEN** 调查的原请求保存 `stop=stop` 且没有工具调用
- **THEN** 同批写入非空 assistant 正文与固定反馈文本,原 result 保留,循环继续;恢复不重复反馈、不重做已成功工具

### Requirement: session 记录绑定 channel 与 owner,重开不自动恢复

> 来源:旧 native-runtime「Rust session 按 channel 绑定实现并显式 rebind」+「Rust recover 保留枚举时的对象身份」的打开语义;改写(新树无 rebind、`bindingId`、implementation_hashes 与 `storage_gate`;registry 键与归属核对改为 `(channel, sessionId)` + `{namespace, id}`)。close-contract-gaps B 起补齐会话管理面:create metadata、显式 open、授权列举与静止删除,共同行为合同见根 [session-service「创建、打开与恢复各自明确」「Session metadata 原子创建与读取」「授权的 Session 列举」「仅删除静止 Session」](../../../../openspec/specs/session-service/spec.md),本规格只规定 Rust 落点。

`AgentServer::create_session(channel, session_id, principal, metadata)` SHALL 以 `(channel, sessionId)` 为 registry 键(同 ID 的不同 channel 是两个 session),先经 `server/agent_server.rs` 的 `metadata_value` 校验可选 metadata(显式非 object → `invalid-metadata`/400,在任何持久化与授权之前;省略与 JSON null 同形),再做 `create` 动作授权与 `session_id` 的 uuid 形状校验(`invalid-session-id`/400),然后按 `data_dir/<channel>/<sessionId>.jsonl` 打开:命中 registry 时 SHALL 先经 `verify_logged` 核对内存对象的持久记录;未命中则 `Journal::open`,`seq == 0` 走 `initialize`(把 `{sessionId, channel, kind, owner, createdAt}` 与命中的 `metadata` 随同一首批原子持久化,interactive 另写主 conversation 与 0 号前缀消息),已有日志经共用的 `restore_logged`(先核对再按原快照恢复并发上限)走 `Session::restore`;幂等重试返回首个保存的 metadata,重试参数不覆盖。落在 `deleted` 墓碑残件上的重试 SHALL 先经 `clear_session_files` 补完清理再初始化全新对象。`verify_logged` SHALL 要求持久 `session` 记录的 `channel` 与请求一致(不一致 → `corrupt-session`/503,即日志放错了位置),并按 `principal_key` 以 `{namespace, id}` 核对 owner(不一致 → `forbidden`/403 且不泄露是否存在;记录没有 owner 时不声明归属,保持可重开)。`create_session` SHALL NOT 自动恢复或派发工作;只有宿主显式调用 `AgentServer::recover()` 才逐个 session 收尾未终态输入(interactive 的同轮打断按[已提交的检查点](../../../../openspec/changes/interrupt-in-turn/specs/session-service/spec.md)显式恢复，普通结果未知的主轮以 `result-unknown` 关闭 turn 并同批丢弃未启动队列、闭合该 turn 未配对调用;workflow/loop 以检查点为锚续行;挂起在已接纳 observe 等待上的子树续等),重复调用幂等。冷加载按 `create_session`/`open_session` 逐 ID 惰性进行,没有全卷扫描式恢复。

`AgentServer::open_session(channel, session_id, principal)` SHALL 在 `read` 裁决之后只打开已存在对象:活句柄核对归属后原样返回;冷日志经 `restore_logged` 恢复并登记(`Session::attach` 交出弱引用),不调度任何工作;缺失、未初始化、撕裂或带墓碑的日志以 `session-not-found`/404 拒绝且零新建(撕裂尾修后的空文件保持为空)。

`AgentServer::list_sessions(channel, principal)` SHALL 是只读列举:channel 级 `read` 把门(`require_authority` 的 `sessionId` 为 `None`),活 session 按 registry 快照排序后逐项经 `Session::view_projection` 投影并各复核一次当前 `read`,他人主体(以 `{namespace, id}` 比对)不出现且不发起回调;冷 session 经 `cold_view` 加载日志只投影、从不登记,被移除与未初始化的日志跳过,放错或损坏的日志按 `corrupt-session` 报告。结果为排序后的有界全集。宿主授权回调 SHALL 在 registry 锁外发起(`if let` 表达式的临时锁守卫不得跨过任何可能重新取锁的调用)。

`AgentServer::delete_session(channel, session_id)` SHALL 仅删除静止 session:`delete` 裁决针对对象自己绑定的 principal(对象缺失时不发起回调);忙碌判据 `delete_busy` 复用 [`session/read.rs`](../../../src/session/read.rs) 的 `open_work_of`(含已开始的关闭)并加一条「loop 调度仍持未来触发」(`holds_no_wait` 取反)。busy 复核与墓碑提交 SHALL 共享"registry 锁 + session 提交锁"的同一段同步边界,成功按序提交 `deleted` 墓碑(`{"sessionId","channel","deletedAt"}`)、结束观察、关闭 Journal 句柄、移出 registry,最后 `clear_session_files` 删除日志文件与 artifact 目录(unlink/rmtree 失败 → `storage-failed`/503)。墓碑使清理中断的残件不再被 list/open/recover/同 ID create 呈现为有效 session;open 只读不代清理,重复 delete 与同 ID create 补完清理后分别报 404 与建立全新对象。

#### Scenario: 错放日志或 channel 不一致
- **WHEN** 请求的 channel 名与日志中 `session` 记录不一致
- **THEN** 以 `corrupt-session`/503 拒绝,该日志不进入 registry,句柄在抛出前释放

#### Scenario: 他人 owner 与冷重开
- **WHEN** 请求 principal 的 `{namespace, id}` 与持久 owner 不同,或 owner 与请求一致但上一进程已崩溃
- **THEN** 前者返回 `forbidden`/403 且不透露存在性;后者重放成功后不自动派发,等宿主显式 `recover()`

#### Scenario: metadata 三态与幂等首存
- **WHEN** create 携带 object metadata、省略、显式 null 或非 object(含对已存在 session 的幂等重试)
- **THEN** 非 object 在任何持久化之前以 `invalid-metadata`/400 拒绝且零文件零追加;object 与身份、归属同批原子保存;幂等重试返回首个保存值

#### Scenario: 清理中断的残件不复活
- **WHEN** 墓碑已提交但文件清理失败(如目录只读导致 unlink 失败),随后 open、重复 delete、同 ID create、list 与 recover
- **THEN** delete 报 `storage-failed`/503 且对象已移出可见集合;open 只读保持 404 不清文件;重复 delete 补完清理后报 404;同 ID create 补完清理后建立全新对象;list 跳过、recover 不复活

真实入口验证位于 `tests/session_management.rs`(12 项,含删除与新输入竞争的忙碌拒绝、已停止 loop 的删除、孤儿与损坏日志的列举处理)。

### Requirement: 实现指纹与显式重绑定(close-contract-gaps C)

> 来源:根 [session-service「Session 实现依赖和显式重绑定」](../../../../openspec/specs/session-service/spec.md);镜像已验收的 Python 参考,结构循 Rust 惯例。

`server/implementation.rs` SHALL 在装配期为每个 channel 计算全局实现标识(availableHash)并存入 [`Binding`](../../../src/server/agent_server.rs) 的 `available_hash`:descriptor 只收该 channel 声明冻结面中影响执行与恢复的输入——kind、声明指令、解析目录身份(provider id + 目录条目)、排序去重后的声明工具名(interactive 为 `channel.tools`,配置与委派目标为其 `tools` 声明;不取解析面,MCP 刷新不移动该标识)、采样声明(输出 token 上限)、恢复上限子集(`maxModelCalls`/`maxToolCalls`——恢复续行按原事实对新部署上限重查;`timeoutMs`/`maxQueuedInputs` 只在接纳时生效、`maxConcurrentTools` 创建即随 session 快照固化,三者不入哈希)、workflow/loop 各命名配置的同形声明、委派目标与 loop `intervalMs`。自定义网关的传输字段 SHALL 按根 [model-catalog](../../../../openspec/specs/model-catalog/spec.md) 进入该 channel 的 descriptor。凭证值、回调与其他 channel 的声明面 SHALL NOT 进入 descriptor。序列化取 canonical JSON(`serde_json` 键字典序紧凑输出)后 sha256,同声明跨重启逐字节稳定;哈希只在本语言声明面内比较,不承诺与其他语言对同一声明逐字节相同。

`create_session` 的初始化批 SHALL 原子首存 `binding` 记录(`{boundHash, availableHash, boundAt}`,bound 即创建时的 availableHash;形状与回放校验由 [records/binding.rs](../../../src/records/binding.rs) 承接,偏离是 `corrupt-session`/503),创建即绑定;冷开经 `Session::restore` 读取该键最新 revision。无 `binding` 记录的旧日志 SHALL 保持原行为:无 `implementation` 视图段、无恢复门、不虚构绑定。有绑定的 session 的视图与列表项 SHALL 恒附 `implementation:{boundHash, availableHash, compatible}`。

检测到漂移(bound≠available)时 session SHALL 保持可查询、允许既有通用取消;`Session::recover()` 的收尾段照常按共享停止顺序落盘(含到期中断的 deadline 终态),随后实现门在 `execute` 门**之前**以 `implementation-incompatible`/409 拒绝续行(零重驱动、零装表、零晋升),不自动用新实现恢复。

`AgentServer::rebind_session(channel, session_id, expected_head, implementation_hash)` SHALL 为显式重绑入口,错误优先级固化为「kind→格式→授权→业务」:非 interactive 直接 `unsupported-capability`/400(零 configure 回调,workflow checkpoint 不隐式迁移);`expected_head` 必须为恰携非空 `branchId`/`head` 两键的对象、`implementation_hash` 非空,否则 400。`configure` 三态裁决 SHALL 针对 session 绑定的 principal 且在任何锁外发起;session 解析与 delete 同形(活句柄直用,冷日志加载不进 registry,缺失/已移除 `session-not-found`/404)。业务复核(整对 `{branchId, head}` 与已提交 current 比较 → `stale-branch`/409;部署标识 → `implementation-mismatch`/409;[`open_work_of`](../../../src/session/read.rs) 同源静止判据 → `session-busy`/409 不隐式取消)与绑定追加 SHALL 共享 session 提交锁的同一段同步边界([session/rebind.rs](../../../src/session/rebind.rs))。成功追加新绑定快照(初始记录经 Journal 版本历史保留)、镜像 bound hash 并返回更新视图;已绑定当前部署的同参重复 SHALL 幂等成功且零追加。追加是纯物理 append:SHALL NOT 装饰 timeline(不建节点、不推进分支头)、不进观察通知、不改任何既有 input/历史/冻结 request/结果/检查点——只有其后新接纳的输入用新绑定。冷 session 可直接 rebind(不经 open、不进 registry;冷路径与并发 create 在同一把 registry 锁下串行)。

真实入口验证位于 `tests/session_rebind.rs`(10 项,逐 Scenario 镜像 `python/tests/test_session_rebind.py`)。

#### Scenario: 显式重绑只影响后续输入
- **WHEN** 当前部署 hash 与 session 绑定不一致，调用方以正确 expected_head 和 hash 重绑
- **THEN** 成功追加新 binding 并返回更新视图，既有 input/历史/冻结请求/检查点不变；错 head/hash 或忙时 409

### Requirement: 阻塞摘要在短提交锁内采用,来源按原版本复查

来源:[共同闭合 step 合同](../../../../openspec/specs/tool-conversations/spec.md)与[S4 设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s4-closure.md)。`core/execution/compaction.rs` SHALL 在 interactive 主轮、workflow/loop 调查及委派 child answer pending 前消费 `ContextHistory` 的同一 records/order/original,摘要沿原模型/owner/期限且不带工具。本地 `P >= B` 与 endpoint `context-overflow` SHALL 共用该准备位置的一次机会;已有 `compactionAttempted` 或无法采用时输入以 `context-budget` 收尾,失败 attempt 保留 `context-overflow`,不得第二次摘要或重发同一 payload。空闲手动采用 SHALL 同批保存 `adoptedOp` 与操作回执，无 replacement，沿创建链投影且不移动 head。start 三事实与阻塞采用/replacement 两事实 SHALL 各在同步短锁内 append/apply,锁不得跨模型等待或宿主授权。失败最多两个真实编号 attempt,无效结构不修复。调查与 loop 的既有 `maxModelCalls` SHALL 把本 conversation 的 answer 与 summary attempt 一起计数。共享 `execution::dispatch` SHALL 在声明窗口下以严格 `P < W-O` 检查冻结请求,W≤O拒派;generation/direct 只消费预算门,不新增压缩。中断摘要 SHALL 在 `Session::recover` 上续做:已提交但未采用的压缩沿用原 `request:<summary>` 与 `compaction:<source>`,已保存候选只复核后采用,否则先把遗留 pending attempt 按原身份记 `stop-unknown`,再以同一下一 attempt 序号(至多两次、原期限、原 execute 权与来源复核)重发;不得新建第二个摘要请求或第二条压缩记录,恢复 SHALL NOT 新增逻辑模型调用。同一输入已有仍开放的压缩时,新轮 SHALL NOT 再开第二次摘要。可配置 headroom/`keepRecent` 不在本要求内。

候选返回后 SHALL 先检查保存的停止、closing与原期限,再通过原 `ContextHistory::authorize` 复核当前来源 read,锁外复核 execute;回调返回后的最终短锁 SHALL 重新检查停止/closing/期限,真实 Journal 拒写不得产生有效采用。ask SHALL 通过 `history_context_through` 消费原闭合物理前缀的采用投影并保存私有 `historyUntilCommit`;来源读取从已选路径祖先 seq 在该上界重建 records/order/raw,经 `source_messages` 还原旧来源后递归授权。内部线性 loop 的绑定验证 SHALL NOT 被描述为公开 `LoopChannel` 已提供 delegation。

#### Scenario: 原期限或执行权在摘要等待期变化
- **WHEN** 摘要等待跨过原 deadline 或宿主在返回合法候选前撤销 execute/read,或先开始关闭/停止
- **THEN** 不采用也不派后续 answer,保持原终态/blocked及期限错误语义,不刷新期限或改写旧消息

#### Scenario: 串行 ask 及冷重放保持原来源
- **WHEN** 同一 caller turn 连续执行两个 ask,随后目标滚动采用或分支 current 变化,再实时或冷开读旧回执
- **THEN** 依据各自实际调用窗口定位唯一请求,只在原路径与准备上界还原来源,后来采用或兄弟 seq 不进入旧闭包,旧请求和读取期间日志不变

### Requirement: Session 公开工具事实由原路径和持久来源读取

Rust SHALL 通过 `session/facts.rs` 的 `Session::tool_facts(ToolFactsQuery<'_>) -> Result<Value>` 兑现根 [工具事实 scope](../../../../openspec/specs/tool-conversations/spec.md#requirement-interactive-工具事实按真实会话读取)、[workflow 有界事实](../../../../openspec/specs/workflow-channel/spec.md#requirement-调查事实和证据读取有界且重新授权) 与 [F11 精确设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-tool-facts.md)。query 从 crate 根重导出，必填 `request_id: &str`、互斥的可选 `conversation_id/investigation_ref` 和 `cursor` 均借用字符串，`until_commit/limit/max_bytes` 为 `Option<u64>`；Default 的空身份经入口校验，不另造 request 对象。surface 的 `FactScope/FactsRuntime/tool_facts` 仍为内部纯 records/order/runtime 解释，不读取 Session、Journal、公共 token 或 artifact。

入口 SHALL 在原 SessionState 短锁内捕获完整物理 seq、原 input.branchId 路径与 actual_tool_calls，路径版本由 Journal 的原批次历史重建；锁外以 usage 的 `authorize_metadata_read/check_metadata_reader` 检查原固定 owner、当前主体和生命周期，基础 read 拒绝优先于范围定位错误，generation 在基础 read 后拒绝 unsupported-capability。continuation SHALL 仅继承原 head checkpoint 明确保留且 completed 的调查及已闭合 root turn，追溯原 source input 的 branch/head/node.seq，嵌套不改归属、不以新 branch.createdSeq 排除已闭合祖先。公共 cursor 在 Session 中 canonical 编码，绑定发起请求、原路径、scope、until 与下一位置；每页按同边界重建，整个规范 JSON 页面计入实际 token 的 UTF-8 字节预算，先 forceRefs 再减尾并重算 token。

`session/fact_read.rs` SHALL 独立消费 `records/read_sources::tool_sources` 的原来源与原 prepared，回调与 artifact IO 全部在锁外；preparedRef 先 sources-only read，再校验原 digest/bytes/规范 JSON 并按实际 prepared 授权。页项无材料时仅交付 metadata，缺失/未声明来源不得冒充空数组。系统成功 `read_artifact` 页 SHALL 先以原页冻结来源做 self read 再按持久 `producerCallRef` 递归原生产者（`p1.` 页缺失或矛盾为 `corrupt-session`，不回退；仅旧裸引用回退最早原 producer；截断成功调用在 `call:` 记录同批持久可选 `continuation:{p1,kind,bytes,digest}`），observe 原 evidence 计数回执前缀与 ask 唯一串行冻结窗口 SHALL 递归保持原版本；ask 经 `historyUntilCommit` 和 context/source_messages 解释压缩来源。`history.rs` 只向 session 内开放 `ask_request/observed_receipts` 两个纯 helper，既有 registry 授权消费者保持原行为。交付前 SHALL 重查基础 read 与本页实际 producer 闭包，不缓存 grants、不执行模型/业务/parse/execute/toModel/凭证/recover 或追加日志。公开工具值分片由下文 `Session::read_tool_value` 条款约束。

#### Scenario: 原工具已从执行装配移除
- **WHEN** 冷开后的 executable registry 不再含原工具，调用方按原 input/scope/cursor 读取已提交事实
- **THEN** 入口仍按原持久 sources 和 prepared 问询当前 read，拒绝/Unknown/关闭不交付；Journal、模型调用与工具执行计数不变。真实定向证据见 `tests/session_tool_facts.rs`，跨语言全量/分发消费/独立 review 不由该文件代替

### Requirement: Session 工具值按原 JSON 字节分片

Rust SHALL 通过 `session/tool_value.rs` 的 `Session::read_tool_value(ToolValueQuery<'_>) -> Result<Value>` 实现 [F11 值分片合同](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-tool-facts.md#事实页与值分片)。query 从 crate 根导出，`request_id/call_ref/field` 是必填借用字符串，scope 字段为 `Option<&str>`，`until_commit/offset/max_bytes` 为 `Option<u64>`；field 字符串在入口校验 arguments/evidence，非法值为 invalid-fact-range/400。读取 SHALL 在同一原状态锁捕获物理快照与固定 owner，复用 `facts::locate/FactView` 的原路径/continuation 上界，锁外使用同快照纯 scope/pairing 解释定位精确 call，不调用公开 facts 重捕获，不导出 records。基础 read 拒绝优先于定位，generation 在基础 read 后 unsupported-capability；未知/跨范围 call 为 investigation-forbidden/403，合法 call 所选字段缺失或顶层 null 为 tool-value-not-found/404，`{value:null}` 是有效已保存 evidence。

`fact_read.rs::MaterialRead::for_value` SHALL 复用事实页的原持久来源、preparedRef sources-only 门及原系统 producer 闭包，回调/IO 在锁外，最终基础 read 与实际闭包重新授权。inline 值经 `evidence::serialize`，artifact SHALL 通过原 digest、声明 bytes、UTF-8 和 JSON 完整校验，分片使用原 raw bytes；不得以解析后重新编码替代原值，也不得从 rawArguments、回执文本或孤立文件补值。facts 默认 reader 继续执行已交付的 canonical artifact 校验；当前 writer 原本输出规范 JSON，两者读取同一实际写入产物。

UTF-8 分片 SHALL 仅按 text 字节预算（缺省65536、1–65536），offset 缺省0，所有 u64→usize 范围转换 checked；起点越界或字符内部为 invalid-fact-range，末端回退到完整字符，无法容纳一字符为 fact-page-too-small，EOF 可返回空 text/done:true。`{text,nextOffset,done,bytes,sha256}` 中完整地址在连续各段保持一致并匹配事实引用；失败/unknown 的原值可在当前权限成立时读取而不升级成功。真实公开验证位于 `tests/session_tool_value.rs`，独立跨语言与阶段审查仍由阶段门执行。

#### Scenario: 原引用值按小预算连续还原
- **WHEN** 调用方以同一原 scope/call/field/until 逐段读取 inline prepared、preparedRef 或 evidence artifact
- **THEN** 保留原 JSON 引号、转义和 UTF-8 字符，拼接得到完整原 bytes/sha256；Deny/Unknown、关闭或损坏 artifact 不交付缓冲值，不调用模型、工具、凭证或 recover，不追加日志

### Requirement: 同步 progress 的声明与冻结

Rust SHALL 按根 [workflow 进度合同](../../../../openspec/specs/workflow-channel/spec.md#requirement-进度来自已提交事实)、[loop 合同](../../../../openspec/specs/loop-channel/spec.md) 及 [F11 输入设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-inputs.md)，从 crate root 导出 `Progress = Arc<dyn Fn(&Value) -> Result<Value> + Send + Sync>`，使用官方 Error/Result；`WorkflowChannel` 与 `LoopChannel` SHALL 提供 `pub progress: Option<Progress>`，None 表示未声明。同步 callable 与 JSON 形态由静态类型保证，不新增动态 noncallable 检查或 async 支持。Clone、loop 的 `as_workflow` 及 `Channel::flow` SHALL 保留原 Arc，Debug 仅展示 is_some，声明冻结和 server/session 装配 SHALL 不调用 progress 或读取其结果。

声明增量只验证装配传递，不在构造期求值；initial 与显式 save writer 的实现边界见下列两条。初次 0.1.0 正式发布前已允许新增公开 struct 字段的 source-breaking 适配，现有 literals 填 `progress: None`，不递增包/schema 版本。真实声明及零调用装配验证在 `tests/progress_declaration.rs`。

#### Scenario: 装配保留 progress 而不求值
- **WHEN** workflow/loop 声明同步 progress 并被 clone、转换为 flow 或装配
- **THEN** 原 Arc 保留、Debug 只显示存在性，声明冻结与装配都不调用 progress 或读取结果

### Requirement: initial 业务投影锁外求值并沿原批接纳

workflow 首输入和 loop 首轮/定时每轮 SHALL 先在短 SessionState 锁内捕获原 branch/head、唯一外部名额或原 waiting schedule、轮序、固定输入与 admittedSeq 等普通 staging 值，释放锁后执行 initial、接纳时刻/期限回调及完整 checkpoint 的同步 progress，不复制整个 SessionState、不预占 input、不登记中间句柄。progress 和 advance SHALL 共用 `records::checkpoint::callback_view` 独立 Value 副本，仅剔除顶层私有 progress，保留 state/saved/requests/investigations/scope/round/schedule。None 不写键；JSON null/false/0 保留；Result 的 Error 原样传播，仅 progress panic 以原生 catch_unwind 映射 invalid-progress/400；Initial 的 invalid-input 与 panic 契约不变。

最终回到原接纳锁 SHALL 优先取同 requestId 的原 Submission，再锁外按当前 read Allow/Deny/Unknown 交付；新 ID SHALL 复查唯一输入名额、root/current/原 head 或原 schedule 相等且 waiting、未 closing、原 due point 仍有效。通过后 input、checkpoint 私有 progress 与 loop schedule SHALL 一次 append，并在原锁完成 apply/句柄登记/start，取消或关闭不能漏等新轮。拒写零采用，不发布 input/检查点/句柄/驱动。定时 staging 返回错误时，blocked 也只可修改同一原 waiting schedule；重入停止、关闭、恢复或另一唤醒先提交则丢弃旧 staging，不再运行回调、不覆盖新事实。取消在锁外 initial/progress 期间先提交时沿等待回执返回上一轮结果，迟到轮零接纳；已接纳 active 轮仍沿原批取消闭合。

#### Scenario: initial 与 progress 在锁外求值
- **WHEN** workflow 首输入或 loop 首轮在短锁捕获 staging 后执行 initial 与 progress
- **THEN** 回调在锁外运行，最终锁内复核名额、head/current 或 schedule，并将 input/checkpoint/schedule 一次 append；拒写零采用

### Requirement: 显式 save 的锁外投影与单检查点版本采用

`WorkflowContext::save` SHALL 保留原 admissible 初门与一次 execute 授权。声明 progress 时，首次两锁外 now 后在原 invocation gate→SessionState 内纯资格复查，并由 Session 捕获最新 checkpoint、`with_saved(value)` prospective 以及 `Journal::versions(WORKFLOW_KEY,None).last().seq`。两锁释放后复用同步 `workflow::evaluate_progress` 与 `callback_view`，返回 Error 原样传播、panic invalid-progress/400；最终 now 也 SHALL 在两锁外读取。再次持原 gate→state 复核 invocation、active investigations、input/branch/loop、停止、期限、closing，并确认 workflow record 版本仍相同后，才沿原 workflow-checkpoint batch/point append/apply，成功后 changed。

版本变化 SHALL 以 invalid-workflow-call 拒绝旧投影，不重跑 callback；同内容重写仍是不同版本，不能只比较 Value 内容；没有 workflow 修订的 request/attempt 批不影响 basis，不能比较 session 全局 seq。不新增 counter、ledger 或 Journal API。无 progress 声明 SHALL 继续原单次 gate→state latest 合并路径，不增加时间、授权或版本读取。任何回调或拒写失败不得部分采用 checkpoint/progress、设置 changed 或发布 point。

request 缓存、调查候选与 finish 保留最近投影；cold/read/恢复准备/continuation 不求值，只有新合法 save 更新。真实公开验证在 `tests/progress_save.rs`，同内容 workflow 替换由 `session/handle.rs::checkpoint_progress_tests` 通过真实 Journal 验证。观察流、独立三语 milestone/full/package 仍另门。

#### Scenario: save 的版本基线不被普通批移动
- **WHEN** 显式 save 声明 progress，期间只有 request/attempt 批提交而无 workflow 修订
- **THEN** 最终仍以原 workflow 版本为基线；版本变化以 invalid-workflow-call 拒绝，不重跑 callback 或部分采用

### Requirement: Session find_input 固定原输入版本和当前材料资格

Rust SHALL 通过 `session/inputs.rs` 的 `Session::find_input(&str) -> Result<Option<Value>>` 兑现根 [Input 稳定读取](../../../../openspec/specs/session-service/spec.md#requirement-input-进度的稳定读取路径)、[F11 输入精确设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-inputs.md) 及 [timeline historyHead](../../../../openspec/specs/timeline-branches/spec.md)。入口只返回纯 `core/surface/inputs.rs::input_view` 的公开 InputView 或 None，复用原 requestId 语法，不交付输入正文/内部 checkpoint/Submission。基础 read 拒绝 SHALL 先于已知/未知与投影错误，关闭为 session-closed/503。known 需要原初始化 session.contentVersion，缺失/畸形为 corrupt-session；unknown 经 read 后 None，不以当前 channel.version 回填。

首个可重入回调前 SHALL 在原 SessionState 锁内捕获 physical seq/records/order/owner、真实 `Submission::is_driving` canonical 输入集合、原 input birth branch/ancestry 版本和 checkpoint 及 producer 集合。interactive 终结输入 historyHead SHALL 为原主 turn 首次 terminal version 的 node；未绑定 queued 为自身 birth node、discarded 为自身首次 terminal node，开放输入为本次捕获的原 birth branch head，不能借 current 或后来 terminal revision。historyHead 为可直接配合原 branch 调用 messages 的 node 字符串，commitSeq 保持物理捕获上界。workflow/loop checkpoint SHALL 从本 input birth 至其终态边界按原 ancestry 的最后 workflow version 选取；旧 loop 还截在下个 input birth 之前并核对原 round，不从 singleton 最新轮或祖先 fallback 取值，continuation 保留自身输入 branch 和区间。

含 output/progress.details/error.details 的交付 SHALL 按键存在性触发当前材料资格，null/false 不跳过。interactive 从原 historyHead prefix 的主会话已消费消息解释 producer；workflow/loop 从本 input 区间/branch 的调查根和冻结后代解释，explicit continuation 完成根仅从其原 head prefix 继承。首回调前仅做纯 producer 定位，锁外复用事实 reader 的持久 sources/原 prepared/source-only artifact 门与系统 relay 闭包，基础 read 与同一固定集合在最终交付前再次检查；每个回调前后验证固定 owner/当前主体/生命周期。direct request 宿主材料沿基础 read，不造工具 lineage；metadata 无正文时不做材料读取。读取 SHALL 不执行 initial/progress/readOutput/advance/parse/execute/toModel/模型/凭证/recover，不写 Journal，不接入 watch。固定 list 由下文独立条款约束。

内部 `capture(state, full_records, physical_seq, request_id) -> Result<CapturedInput>` SHALL 只枚举 Journal 内存版本并解释祖先路径；`CapturedInput { view: HistorySnapshot, workflow: Option<Value>, history_head: Option<String> }` 不保存权限。事实模块只放宽 `original_view/capture_path` 的 session 内可见性，材料模块只放宽 `messages/message_producers` 的 session 内可见性；函数体、值分片和 artifact 校验保持不变。

#### Scenario: 终态历史与旧轮不会滑向当前提交
- **WHEN** 旧输入已完成，后来 turn/current branch 或 loop 下一轮已有提交，读取旧 requestId
- **THEN** 返回本次物理 commitSeq，但旧 input 的原 branch/historyHead、原 checkpoint、progress 和材料集合不变；授权回调重入追加/rewind/close 不死锁，不改变所捕获版本或交付关闭后的正文

真实入口验证位于 `tests/session_find_input.rs`。本 reader 增量本身不实现 progress writer（initial 的独立证据见 `tests/progress_initial.rs`）；合法已保存 progress/details 的 reader 故障注入仅证明历史版本选择和材料键资格，不能作为 progress 求值/提交能力的证据。独立 review 与跨语言阶段门仍另行执行。

### Requirement: Session list_inputs 按固定物理首次接纳序交付整页

Rust SHALL 提供 `Session::list_inputs(InputQuery<'_>) -> Result<Value>`，`InputQuery { cursor: Option< &str>, limit: Option<u64> }` 从 crate 根导出并实现 Default。共同语义见 [F11 输入分页](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-inputs.md#固定版本与分页)。limit 缺省50、范围1–200，越界 invalid-input/400；返回 `{untilCommit,items,nextCursor}`，无更多项 cursor 为 null，空集合显式 items:[]。输入集合 SHALL 按 Journal.order 的物理首插顺序并以固定 snapshot key membership 过滤，保留同批 changes 原序、所有 branch/loop 各轮，不能用 requestId 或 acceptedAt 排序。

`session/input_list.rs` SHALL 在首个 host callback 前的同一短 SessionState 锁内固定 owner、physical upper/full、真实 `Submission::is_driving` runtime，并为本页逐项调用 `inputs::prepare` 固定原 view/checkpoint/historyHead/producers；不调用公开 find 重捕获。cursor 沿现有 canonical JSON/hex 工具编码，exact shape 绑定 kind=inputs、channel/sessionId、untilCommit、nextPosition，重编码必须一致；future upper、cross identity、shape/type/canonical 异常或不能指向集合下一项的位置为 invalid-cursor/400。DTO commitSeq 为固定 upper；后来 append/rewind/cold 不改变集合/原 head/checkpoint，本地 runtime 每页重新捕获，不能在 token 固定 working。

find 与 list SHALL 共用 `inputs::driving_runtime/prepare/qualify_delivery`。基础 read 通过后，锁外一页复用同一 MaterialRead，授权所有 selected producer，随后再次基础 read 与同集合完整闭包检查及最终固定 owner/当前主体/生命周期复查；无锁跨 callback/artifact IO。任一项失败不交付部分页；不读取未入页材料，null/false 正文键仍触发资格，无正文 metadata 不要求材料来源。preparedRef 先 sources-only allow 再 IO；读取不执行工具、业务回调、模型、凭证、initial/progress/recover 或追加日志。

#### Scenario: 旧游标经过真实调查恢复替换
- **WHEN** 首次页固定原 upper，后来同 key 调查经真实 recover 替换 root turn，再读取旧 cursor 后页
- **THEN** 原同 request 归属与 fixed upper 截断仍定位旧 root/turn/material，后来 producer 不进入旧页，旧来源撤权拒绝整个交付；facts/helper 既有函数体保持

真实定向证据见 `tests/session_list_inputs.rs`。reader-only same-batch/已保存 progress fixture 仅验证读取解释，不作为 progress writer 已实现的证据；独立审查与 F11 阶段门另行执行。

### Requirement: 只读投影从已提交记录派生且不写事实

> 来源:旧 native-runtime「Rust session 活动从原 Journal 派生」+「Rust 完整 Records 的基础统计读取」的读取纪律；当前 view/messages/safe_points、activity 和 usage 均有独立入口，观察流与正文资源按后续实现分别登记。

`core/surface/views.rs` SHALL 负责通用 surface 投影，`session/branch_view.rs` SHALL 负责 interactive/workflow 当前分支摘要的纯派生：`submission_view(record)` 把已收尾 input 记录映射为 `Submission::wait()` 结果(`completed` 带 `output`、`cancelled` 不带 code、`failed`/`blocked`/`discarded` 各带稳定 code——blocked 是可恢复检查点,discarded 是被级联丢弃的排队输入);`session_view(...)` 构造稳定基础摘要 `{sessionId, channel, kind, status, createdAt, capabilities:{rewind}}`，`capabilities.rewind` 按 kind 取值（interactive/workflow 为 true，generation/loop 为 false，与 Python/TS 同一常量）；interactive/workflow 的 `Session::view` 在 `session/branch_view.rs` 同一状态锁内以 checked timeline 的 current 和该 branch 自己接纳的 inputs/主 turns 派生 status 与 active，返回 `branch:{branchId,head}`；无已提交 current 时返回 `branch:null`、`status:open`、`active:false`。interactive 保持 branch 内开放主 turn → 排队 → 最近 turn 终态规则，workflow 保持 branch 内第一条未结束 input → 最近非 `discarded` 终态规则；active 由 branch 内业务未终结输入/开放主 turn 派生，不读 Submission 本地 driving 标记。空分支不继承祖先状态，取消业务终态可先于本地 cleanup；查询只读，不追加、派发或恢复。generation/loop 的摘要形状保持既有行为。`loop_view(record)` 只投影调度事实(`status`/`active`/`rounds`/`anchorAt`/`intervalMs`/`nextAt`,停止与受阻追加 `stoppedAt`/`blocked`),固定输入的 requestId 与任何一轮正文都不流出;`message_page(messages, cursor, limit)` 按物理下标分页公开角色 `user`/`assistant`/`tool`,0 号 system 前缀不返回,`limit < 1` → `invalid-input`,`nextCursor` 只在还有更多时给出,tool 条目携带的是有界投影文本与配对字段而不是原始证据值。读取入口 SHALL 先做能力分派再取 `read` 授权:非 interactive 的 `messages` 拒绝 `unsupported-capability`。投影 SHALL 只读锁内快照并在锁外授权,不追加日志、不调用模型或工具、不恢复或重做工作;记录损坏 SHALL 保持 `corrupt-session` 语义,不降级成空列表。`Session::activity` 与 `Session::usage` 的固定快照及当前读取检查分别由活动入口场景和 usage 条款约束。

#### Scenario: 读取不改变执行
- **WHEN** 调用方反复读取 `view()`、`messages()` 或 `safe_points()`
- **THEN** 日志 `seq` 与 `records` 不变,不产生新 input/turn/call 记录,也不唤醒或取消任何在途执行

#### Scenario: 固定活动快照的 Rust 入口
- **WHEN** 调用方通过 crate 根导出的 `ActivityQuery<'_>` 调用 `Session::activity`，按需指定 conversation 或 branch/head
- **THEN** `session/activity.rs` 复用 `HistorySnapshot::capture` 在原短锁内固定所选 records/order/seq 及真实本地 dispatch/driver 摘要，锁外复用 usage 的 metadata read 检查并交付 `core/surface/activity.rs` 纯投影；行为遵循根 [session-service 活动合同](../../../../openspec/specs/session-service/spec.md#requirement-session-活动投影与范围观察) 与 [F11 第二增量](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-surface.md#第二增量activity-固定快照)，不因查询启动或恢复工作，不预建 watch 或内容预览

#### Scenario: 投影不泄露私有与轮内正文
- **WHEN** interactive 读取消息分页,或 loop 读取 `session.loop` 段
- **THEN** 0 号 system 前缀与定时轮的 requestId、检查点正文、调查历史都不出现在投影里

### Requirement: 同轮原位打断与四断点显式恢复

Rust SHALL 在 crate 根导出 `SubmitMode`（`FollowUp`/`Steer`/`Interrupt`）与 `SubmitOptions<'_>`，并提供 `Session::submit_with_options`、`Session::interrupt_turn` 与 `Session::interrupt_turn_on_branch`，链接共同 [精确主轮打断合同](../../../../openspec/changes/interrupt-in-turn/specs/interactive-channel/spec.md) 与 [恢复矩阵](../../../../openspec/changes/interrupt-in-turn/specs/session-service/spec.md)。`InteractiveChannel::max_model_calls` SHALL 接入 `definitions/configuration.rs` 的 `limits.maxModelCalls` 宿主上限与 `server/implementation.rs` 的恢复上限哈希；`core/execution/tree_quota.rs` 对主对话只扣共享输入树 `selection` 额度（耗尽为 `model-call-limit`）。

`session/admission.rs` SHALL 在首个宿主回调前捕获分支与候选 `(requestRef, attempt)`，锁外完成 `submit` 授权与时间读取后，于 `SessionState::commit_interrupt_batch` 单批提交 `input:<id>(status="pending")`、`interrupt:<requestRef>:<attempt>`、物理 `kind="interrupt"` 说明消息及已观测计量的 `pending` attempt，再经 `core/model/observation.rs` 的单次尝试 `watch` 通道中断采样且不触发整轮 `Submission::cancel`。`core/model/attempt.rs` 在 `ATTEMPT_INTERRUPTED` 上至多非阻塞排空 64 条就绪 `usage` 事件并忽略迟到 `delta`/`result`；`session/steer.rs` 按全卷物理接纳序合并 `pending` 与截点前 `steer`、在冻结前复核共享树额度、将收紧期限经 `deadline_tx` 传播给在跑主/子采样，并在累计至少两条外部输入纳入后清空续采请求的 `submitterInputId`。`core/execution/interactive.rs` 在接受工具批模型结果时将有序候选私存至 `attempt.candidates`（超限参数写 `argumentsMarker` 附件），`Session::recover` 按未认领、已认领未冻结、已冻结零 attempt、已登记 pending attempt 与已存工具候选五类检查点精确恢复且零重采样。

#### Scenario: 单次采样局部取消与候选恢复
- **WHEN** 在途主回答采样被 `interrupt_turn` 打断，或续采在保存工具候选后、声明 `call:` 前中断并执行 `Session::recover`
- **THEN** 局部取消只中止目标 attempt 而不触发整轮取消或影响存活委派子对话；候选断点恢复直接还原有序工具调用与 `argumentsMarker` 参数并只声明一次，零重采样

