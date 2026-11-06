# native-runtime Specification

## Purpose

规定 Solaris Python SDK 的原生实现约束:存储引擎与提交顺序、协程与生命周期边界、错误映射、依赖与打包边界、记录解释层与模块落点。共同功能、公开 HTTP 资源与字段、幂等、授权、停止、冻结请求和恢复语义由根 OpenSpec 规定;本规格只说明 Python 如何兑现它们,链接[根共享规格](../../../../openspec/specs/),不复制行为条款,也不另行定义公开行为。

本规格按语言分层引用:[multilanguage-sdk](../../../../openspec/specs/multilanguage-sdk/spec.md)(原生边界与版本)、[session-service](../../../../openspec/specs/session-service/spec.md)(接纳、恢复、卷独占)、[session-configuration](../../../../openspec/specs/session-configuration/spec.md)、[generation-channel](../../../../openspec/specs/generation-channel/spec.md)、[interactive-channel](../../../../openspec/specs/interactive-channel/spec.md)、[workflow-channel](../../../../openspec/specs/workflow-channel/spec.md)、[loop-channel](../../../../openspec/specs/loop-channel/spec.md)、[tool-conversations](../../../../openspec/specs/tool-conversations/spec.md)、[timeline-branches](../../../../openspec/specs/timeline-branches/spec.md)、[model-catalog](../../../../openspec/specs/model-catalog/spec.md)、[usage-statistics](../../../../openspec/specs/usage-statistics/spec.md) 与 [conversation-delegation](../../../../openspec/specs/conversation-delegation/spec.md)。

实现位于 `python/src/solaris_agent/`(src 布局,包根 `solaris_agent`)。本规格的每条约束都以该树中现有模块为落点并可在其中核对。重写后从零生长的包只实现了进程内 SDK:HTTP/SSE 交付、认证与部署归使用方,`python/` 不含 http/skill/adapters 目录。根合同已规定而当前未实现的能力(MCP 工具、usage 逐字段确认与查询、watch/activity、session metadata 与删除、channel rebind、压缩触发与提交)没有 Python 实现约束落点,因此不在本规格登记;它们的缺口由根合同与[实现矩阵](../../../../docs/implementation-matrix.md)记录,不因本文件存在而被视为已交付。

## Requirements

### Requirement: 并行调查登记仍由原 Context 持有

Python SHALL 在原 `WorkflowContext.investigate` 第一次外部等待和宿主回调之前登记本 invocation 的稳定 key，以 finally 释放；不同 key 沿原 asyncio 组合重叠，不新增调度器。创建拒写不采用carrier，候选在所有时间回调之后读取最新 checkpoint 并只合并自己的 key。save/finish 最终同步提交和 invocation 结束资格 SHALL 遵循根 [workflow-channel](../../../../openspec/specs/workflow-channel/spec.md#requirement-同一-advance-显式组合不同调查)及 [S7设计](../../../../openspec/changes/rewrite-native-sdks/design-s7-investigations.md)，不复制 Session 的持久状态。

`execution/qualification.py` 的 `ConversationRun` SHALL 为调查及其创建链上的 child 捕获不可替换的原 Context 检查；持久 carrier 不存可更新的当前 token。原 driver SHALL 先撤销，再按原 Session 停止等待上界取消和回收本次调用任务及原 input 已拥有的后代任务；无界宿主 await 不阻塞关闭。模型 `_consume` SHALL 在原期限时钟之后、实际 `protocol.stream` 前消费可选资格，工具投影 SHALL 在宿主回调之后、artifact 物化前消费；未绑定资格的主 turn、普通 child 和恢复载体保留原配对路径。冷恢复 SHALL 不带旧进程资格。

#### Scenario: 同 key 任务重叠调用
- **WHEN** 宿主在同一 advance 中通过 asyncio task 组合两次相同 key investigate
- **THEN** 第二项在新外部动作前拒绝，原调查继续；已提交兄弟候选在后续key提交时保留

### Requirement: 主 steer 使用原 Session 同步提交边界

Python SHALL 按根 [interactive-channel](../../../../openspec/specs/interactive-channel/spec.md#requirement-steer-在主-step-边界纳入) 与 [S5 设计](../../../../openspec/changes/rewrite-native-sdks/design-s5-steer.md)，由 `session/admission.py` 统一接纳 `mode="followUp"` 与 `mode="steer"`；`session/steer.py` 只借用原 Session 的 inputs、turns、Journal 和 Submission 表，不另建队列或 driver。主 `core/execution/interactive.py` SHALL 在原工具批配对后以及完成门调用 Session 薄端口；最终 `session/interactive.close_turn` SHALL 在最后一个宿主回调之后再次读取当前 pending 集，再同步 claim 或提交终态。`end` 的原配对消息 SHALL 先占用物理位置，steer 用户消息使用更新后的计数。

未纳入输入的终态处置 SHALL 仍由 `session/interactive.py` 的原停止、失败及恢复组批路径承担；FIFO 晋升只消费 next-turn。成员结果从原 turn 投影，取消和有限收尾定位原 turn.requestId 对应的驱动句柄。冷重放 SHALL 只恢复这些持久事实，不能调用 claim 或派发。

#### Scenario: 完成门的时钟回调重入接纳
- **WHEN** 主 turn 的完成时间回调接纳了新 steer，异步完成门此前已通过
- **THEN** 最终同步提交片段重新 claim 并把 deferred 返回原循环，旧候选不结束 turn；原模型和工具额度继续累计

### Requirement: JSON 定义与 Python 回调分离

> 来源:旧 native-runtime「JSON 定义与 Python 回调分离」;改写(工厂名、模块落点与恢复入口按新树)。

Python SDK SHALL 以 `definitions/` 的纯声明值(`define_generation_channel`、`define_interactive_channel`、`define_workflow_channel`、`define_loop_channel`、`define_tool`)加宿主 callable 装配运行时,把可持久化配置与部署代码分开。Python 侧工厂参数与公开方法 SHALL 使用 `snake_case`(`registered_tools`、`interval_ms`、`read_output`),持久记录与共享 JSON 字段 SHALL 保留共同拼写(`sessionId`、`requestId`、`turnId`、`callRef`、`deadlineAt`、`scheduledAt`、`nextAt`)。`server/agent_server.py` 的装配绑定 SHALL 只在内存持有 callable;只有 `definitions/` 的声明值、`records/` 的记录与 `core/` 的派生事实进入 Journal。冷重放 SHALL 由 `session/session.py` 的 `Session.restore` 与宿主当前装配重建执行,不序列化、不反序列化函数或 Python 对象图,也不按记录猜测替代实现。interactive/workflow/loop 的 definitions SHALL 校验可选 `limits.maxConcurrentTools` 为正安全整数;generation 的 limits allowlist SHALL 拒绝该字段。`server/agent_server.py` SHALL 将可选工具并发值写入 session 记录的内部 `toolLimits`,`Session` SHALL 复制 channel limits 并在恢复时以该快照还原原值(缺省仍为 absent),不因同名 channel 的新装配放大既有 session 配置;快照校验失败视为 `corrupt-session`。

#### Scenario: 记录引用的配置不在当前装配中
- **WHEN** 已提交 workflow 检查点引用的配置名在当前装配中不存在,宿主重开 session 后继续调用 `ctx.request` 或 `ctx.investigate`
- **THEN** `session/session.py` 的 `Session.configuration` 以 `invalid-workflow-call` 拒绝该次调用,检查点与历史仍可读,SDK 不构造替代回调也不改写检查点

#### Scenario: 回调不进入持久数据
- **WHEN** 审阅任一批次写入的 JSONL 行或内容寻址 artifact
- **THEN** 其中只有声明值、记录与证据数据,没有函数、模块路径或闭包的可执行表示

### Requirement: 公开导出面与装配期克隆

> 来源:旧 native-runtime「Python SDK 公开边界与装配隔离」;改写(删除旧 `AgentServer` 私有装配映射与 `_storage_gate` 叙述,保留复制语义与不构成沙箱的边界)。

`src/solaris_agent/__init__.py` 的 `__all__` SHALL 只声明九个公开名字:`create_agent_server`、`define_generation_channel`、`define_interactive_channel`、`define_loop_channel`、`define_tool`、`define_workflow_channel`、`WorkflowContext`、`ServiceError`、`ModelError`;其余子模块属性 SHALL NOT 视为公开 API。`definitions/provider.py` 的 `validate_provider` SHALL 克隆 provider 声明,`definitions/tool.py` 的 `define_tool` SHALL 克隆 `parameters` 并冻结 `sources` 列表,使宿主在交给 `create_agent_server` 之后修改原 JSON 不改变已装配绑定。`core/tool/registry.request_specs` SHALL 为每个请求再克隆一次工具 schema,使已冻结请求不随定义对象变化。`core/tool/arguments.prepare` SHALL 使用定义期克隆的 `ToolDefinition.parameters`,不接收宿主原 JSON。SDK 不声称隔离或复制宿主闭包,实现代码及其摘要由宿主负责;该边界不构成 Python 反射机制下的安全沙箱。

#### Scenario: 宿主修改已传入的定义对象
- **WHEN** channel/tool/provider 声明已交给 `create_agent_server`,宿主随后修改原 `parameters`、`sources` 或 provider JSON
- **THEN** 已装配绑定与后续请求冻结仍使用定义期副本,装配结果与持久快照不随原对象变化

#### Scenario: 冻结请求与参数校验互不共享可变 schema
- **WHEN** 宿主修改 `registry.request_specs` 返回的某个工具 schema 项,或修改 `ToolDefinition.parameters` 之外的原声明 dict
- **THEN** 该请求已冻结的工具面与 `arguments.prepare` 校验使用的 schema 各自独立,不出现一方修改影响另一方的事实

### Requirement: 工具注册与各层工具上限

> 来源:旧 native-runtime「注册工具受 channel 与 conversation 上限约束」;改写(按新树的 server 注册、channel 名单、配置与 delegation target 解析)。

`create_agent_server(registered_tools=...)` SHALL 是唯一的用户工具注册入口;`core/tool/registry.py` 的 `build_registry` SHALL 拒绝非 `ToolDefinition` 条目与重名(`invalid-tool`)。interactive channel 声明的 `tools` SHALL 是该主 conversation 的用户工具上限;workflow/loop channel 的每个 `execute.configurations[name].tools` 与 delegation 每个 target 的 `tools` SHALL 在装配期各自解析为独立上限;名单中出现未注册名 SHALL 使装配以 `invalid-channel` 失败,且不创建任何 session 记录。generation channel 与 `ctx.request` 的直接采样 SHALL 结构上不获得工具。`core/tool/registry.request_specs` SHALL 把本次请求的有效用户工具、注入的 `read_artifact`、`end`(调查/child 用配置声明的候选 schema)以及声明 delegation 时的四个 `conversation_*` 系统工具冻结进请求;保留名 SHALL 在 `define_tool` 阶段以 `reserved-tool-name` 拒绝。

#### Scenario: 装配期出现未注册名
- **WHEN** channel、workflow 配置或 delegation target 声明了 server 未注册的工具名
- **THEN** `create_agent_server` 以 `invalid-channel` 失败,不建立数据卷内任何 session 文件或 schema 绑定

#### Scenario: 模型调用冻结面之外的工具
- **WHEN** 模型在无工具请求中返回 toolCalls,或在冻结工具面内伪造未提供工具名
- **THEN** 无工具面按 `unexpected-tool-call` 失败终态收尾,冻结面内的未知名按单调用 `tool-not-allowed` 回执落地,均不派发

### Requirement: 目录身份在装配期解析,请求冻结 model 与 wire

> 来源:旧 native-runtime「Python provider 目录与请求模型身份」;改写(删除旧授权 `access.model` 与恢复重解析语句;新树授权形状不含模型,attempt 也不持久模型身份)。

`create_agent_server` SHALL 以 providers 列表建立唯一目录,重复 id 以 `invalid-provider-id` 拒绝;每条角色 `provider/model` 字符串 SHALL 经 `definitions/provider.split_model` 解析成目录项,未知 provider → `unknown-provider`、未知 model → `invalid-model`。provider、目录项与工具名单的绑定 SHALL 在装配期固定并随 session 持有,执行期不重查声明。`core/model/request.build_request` SHALL 冻结一个请求记录:目录 key(`model`)、锁定 wire(`wireModel`)、取采样声明与目录上限较小值的 `maxOutputTokens`、执行归属 `purpose` 与 `owner`(取值与语义见 [usage-statistics](../../../../openspec/specs/usage-statistics/spec.md)「冻结请求携带执行归属」)、消息与工具 schema 的克隆、`frozenAt`;`core/model/attempt.run_attempt` SHALL 只以该冻结 payload 发送。授权回调 SHALL 只接收 `{action, channel, sessionId, principal}` 或工具动作的 `{action, channel, sessionId, principal, tool, sources}` 形状,不携带模型 key。

#### Scenario: 相同 wire 的不同目录 key
- **WHEN** 两个目录项声明相同 `wireModelId`,channel 分别绑定这两个 key
- **THEN** 每个请求的 `model` 保留各自 key、payload 使用该目录项的 wire,互不替代

#### Scenario: 采样上限与目录上限
- **WHEN** channel 声明的 `maxOutputTokens` 高于或低于目录项上限
- **THEN** 冻结请求取两者较小值,采样声明不能抬高模型上限

### Requirement: 普通工具组由原 asyncio 驱动任务收束

Python SHALL 按根 [工具批合同](../../../../openspec/specs/tool-conversations/spec.md) 和 [S6 设计](../../../../openspec/changes/rewrite-native-sdks/design-s6-tools.md)在 `core/tool/batch.py` 消费冻结上限,缺省路径保留原串行实现。显式并行组的 worker SHALL 只等待宿主返回的 awaitable 并返回内存结果;`receipt.py` 的 Journal 提交、消息索引分配及结果采用 SHALL 仍由原驱动任务执行。组等待 SHALL 使用原绝对 deadline 的剩余时间;退出时取消未结 worker 并有限让出清理,不得以无界 gather 阻塞 Session 关闭。吞取消的迟到 worker 没有提交或推进资格。`receipt.open_running` SHALL 保留已有 prepared 与终态守卫,`delegation.state.suspended_wait` SHALL 排除显式未派发的 observe 占位,已接纳等待仍由原恢复路径续等。

#### Scenario: 组内工具不返回
- **WHEN** 原输入期限到达或宿主取消,组内 awaitable 仍未返回
- **THEN** 原驱动任务中断组等待并沿原所有者收束,迟到 worker 只能返回内存值,不能追加 Journal 或派发后组

### Requirement: 单事件循环拥有执行状态,提交就地串行

> 来源:旧 native-runtime「单事件循环拥有执行状态」;改写(新树没有存储锁、epoch 与观察器发布队列,串行性改由同步提交片段与已提交状态复查保证)。

同一 `AgentServer`、其 `Session` 句柄与全部驱动任务 SHALL 在一个 `asyncio` 事件循环内使用。`session/session.py` 的提交路径 SHALL 不加锁、不在批次中间让出控制权:批次校验、`Journal.append` 与 `Session.apply_batch` 内存镜像 SHALL 位于同一同步片段,使并发任务只能看到整批或零批。模型、工具、授权与凭证等待 SHALL 以 `await` 发生在批次之外。授权返回后、真正派发前,`core/tool/batch.py` SHALL 以 `input_settled` 复查输入是否已收束;迟到模型结果 SHALL 由 `core/tool/receipt.open_running`/`commit` 的状态守卫与 `core/execution/interactive._discard_late` 丢弃或等价闭合。期限 SHALL 由 `core/model/attempt.run_attempt` 的 `asyncio.wait_for` 施加,取消 SHALL 沿任务取消传播,`asyncio.CancelledError` 不被吞掉。当前实现没有许可池与存储锁,本规格不为其规定语义。

#### Scenario: 授权挂起期间落盘停止决定
- **WHEN** 一次工具派发停在宿主授权回调上,另一任务提交停止决定并闭合该 turn 未配对调用
- **THEN** 授权返回后该调用按收束原因闭合为 `not-executed`、零外部动作、不重复配对;批次不会把已闭合 call 改回 running

#### Scenario: 并发任务同时提交
- **WHEN** 同一 session 的两个任务在同一轮事件循环内各自提交批次
- **THEN** 每个批次整体出现在 `Journal.records` 与内存投影中,任何读者都不会看到半批事实

### Requirement: 普通输入在同步提交段绑定分支

来源:[timeline-branches](../../../../openspec/specs/timeline-branches/spec.md) 的身份与执行接纳合同、[S3 SDK 接纳接口](../../../../openspec/changes/rewrite-native-sdks/design-s3-integration.md#sdk-读取与接纳接口)。

`Session.submit(*, request_id, content, branch_id=None)` SHALL 转发至 `session/admission.py` 的同步接纳函数;requestId 的全 session 幂等查找 SHALL 先于新输入参数校验,命中时仅在当前 `read` 权成立后返回原 Submission。`admission._lookup_submission` SHALL 为 submit、interrupt_and_send 与 continuation 共用的纯查找,只将字符串交给既有 `Session._submissions`;非字符串 SHALL 跳过该查找,沿各入口既有分支、授权与定位顺序到达 `_validate` 时以 `invalid-request-id`/400 拒绝,不得在字典查找泄漏 `TypeError`,也不把正文、branch 或完整 ID 格式校验提前到旧 ID 返回之前。分支检查、staging、append、apply 与句柄登记 SHALL 沿用同一无 `await` 片段,不引入 `asyncio.Lock`、epoch 或回滚。interactive/workflow 的 staging SHALL 从该片段的 current 保存输入 `branchId`,包括 queued;原记录克隆保留它,消息不重复保存分支标记。workflow 初建分支 SHALL 通过实际 timeline metadata 识别:`baseHead` 对应无 parent 的 root,且 branch 的 `createdSeq` 等于该 root 的 `seq`;普通 content 不在 rewind 分支重新解析 initial。generation/loop 缺省接纳 SHALL 在检查 timeline 之前沿用原 staging,显式 branch 沿共同不支持语义拒绝。continuation 不由普通 content 实现。

#### Scenario: 在新分支重试旧输入
- **WHEN** session 从 A rewind 到 B,调用方以 A 的原 requestId 和非法新 content、显式旧 branch 重试
- **THEN** 当前 read 权成立时返回 A 的原 Submission 与结果,不追加记录、不占 B 的输入名额;拒绝或无法确认 read 时沿原授权三态返回错误

#### Scenario: workflow fork 不再调用 initial
- **WHEN** workflow 初始输入已在真实 root 接纳,随后从持久点 rewind 并用新 requestId 提交普通 content
- **THEN** 在 `parse_initial` 之前以共同错误语义拒绝,原解析计数、记录与句柄登记均不改变

### Requirement: cancel 的停止目标绑定原 branch

来源:[timeline-branches](../../../../openspec/specs/timeline-branches/spec.md) 与 [S3 控制接线](../../../../openspec/changes/rewrite-native-sdks/design-s3-integration.md#续行与控制的后续接线边界)。

`Session.cancel(turn_id=None, *, scope=None, queue=None, branch_id=None)` 与 `Session.interrupt_and_send(*, request_id, content, turn_id=None, scope=None, queue=None, branch_id=None)` SHALL 保留公开签名并薄委托至 `session/stop.py` 的对应 async 函数。该模块 SHALL 仅借用既有 Session 协调目标解析、参数规范化、停止 staging、append 与 mirror,不反向导入 Session、不增加 controller、Protocol、状态容器或回调端口。Session SHALL 继续唯一持有 Journal、投影、驱动任务与生命周期;`_settle_stop`、`stop_wait`/`STOP_WAIT_SECONDS`、`record_stop_unknown`、`when_idle`、close 与恢复 SHALL 留在 `session/session.py`。interactive/workflow 的 `stage_cancel`、branch_control 的捕获/复核、admission 的身份查找/校验与 delegation child 的任务级联 SHALL 保持原所有者。共同语义见[根 session-service](../../../../openspec/specs/session-service/spec.md#requirement-有限取消与关闭),本项只迁移内部事务职责。

`session/stop.py` 的 `cancel` SHALL 只为 interactive/workflow 提供 branch 绑定。操作开始时,实现 SHALL 捕获显式 `branch_id` 或原 `current.branchId`,并在调用宿主 cancel 授权前完成捕获;给定空值或非字符串 branch SHALL 返回 `invalid-branch-id`,generation/loop 的有效显式 branch SHALL 返回 `unsupported-capability`,省略 branch 时沿用原行为。会话级目标 SHALL 只在捕获 branch 自己的 inputs 中选择,不得把祖先分支终态当成当前空分支的取消对象。

精确 `turn_id` SHALL 仍只通过主 `_inputs` 中的 `turnId` 寻址,child/investigation turn 不可寻址;目标 input 的原 `branchId` 必须等于捕获 branch,否则沿用 `nothing-to-cancel`。匹配的已终态目标 SHALL 在当前 cancel 权成立后只读返回原回执,即使 branch 已冻结,不得写记录。未点名或仍开放的精确目标 SHALL 在授权之后以及停止批最终 append 边界复核捕获 branch 仍是 current;若已切换 SHALL 报 `stale-branch`,不得转向新 branch。检查、停止批装配与既有 append SHALL 保持同步无 await 的提交边界;取消选择、停止优先、有界 join、stop-unknown 记账与队列推进保持原语义。组合打断的接纳与幂等定序见下方独立约束。

#### Scenario: 授权重入切换并接纳新 branch
- **WHEN** cancel 捕获 A,其宿主授权回调 rewind 到 B 并在 B 接纳输入,随后授权通过
- **THEN** 外层 cancel 返回 `stale-branch`,不写 stop 或终态,B 的输入与执行保持不受影响

#### Scenario: 冻结 branch 上读取精确终态
- **WHEN** A 的主 turn 已终态,随后 rewind 到 B,调用者在当前 cancel 权成立时以原 turnId 和 branch A 重试
- **THEN** 返回 A 的原终态回执且 journal 不增长;branch B 或 child turn 不匹配时返回 `nothing-to-cancel`

#### Scenario: 空 workflow 分支与非 timeline kind
- **WHEN** workflow rewind 到尚无自身 input 的空 B 后执行 session-wide cancel,或 generation/loop 显式提供 branch
- **THEN** workflow 报 `nothing-to-cancel` 且不触碰祖先;generation/loop 对显式 branch 报 `unsupported-capability`,省略时继续既有取消语义

### Requirement: interrupt_and_send 将新接纳绑定原 branch

来源:[timeline-branches](../../../../openspec/specs/timeline-branches/spec.md) 与 [S3 控制接线](../../../../openspec/changes/rewrite-native-sdks/design-s3-integration.md#续行与控制的后续接线边界)。

`Session.interrupt_and_send(*, request_id, content, turn_id=None, scope=None, queue=None, branch_id=None)` SHALL 保留当前 cancel 授权,授权后重新按全 session requestId 查找原 Submission;命中时 SHALL 经当前 read 授权后返回同一句柄,不校验本次 branch/content/turn/scope/queue、不再次停止、不追加记录。拒绝或无法确认任一权限 SHALL 沿原三态返回错误。为让新 ID 在宿主 cancel 授权前固定目标,实现 SHALL 在授权前仅以幂等表判断是否需要捕获 branch;已有 ID 不得先调用会拒绝非法 branch 的捕获函数,授权回调重入接纳同一 ID 后亦须按旧 ID 返回。

新 ID SHALL 通过 `session/branch_control.py` 捕获 interactive/workflow 的显式 branch 或原 current,授权后复核仍为 current。精确 turn SHALL 仍仅通过主 input 绑定解析,并以 `require_input_branch` 核对原 branch;不匹配沿原 `nothing-to-cancel` 拒绝。没有开放目标或匹配目标已终态时 SHALL 退化到原 `submit(branch_id=捕获目标)` 纯接纳,不返回旧 turn 回执、不写 stop;workflow fork 的普通 content 仍沿 admission 返回 `invalid-input`,generation/loop 默认降级不变,有效显式 branch 沿 `unsupported-capability` 拒绝,旧 ID 保持上述读取优先。

开放目标 SHALL 由 `session/stop.py` 沿原 `admission._validate`、`cancel_choices`、preserve 容量检查、`interactive.stage_admission` 与 `_stage_stop` 路径装配;新 input SHALL 保存捕获 branchId,并继续通过 keep/pending 排除同批 discard。两批 staging 完成后、最终 append 前 SHALL 再以 `branch_control.require_current_branch` 复核捕获目标,阻止宿主授权或时钟回调重入切换后的过时提交。接纳与停止 SHALL 保持一次 `Session.append`;Submission 登记 SHALL 继续夹在 append 与 `_mirror_stop` 之间,最后调用既有 `Session._settle_stop`,保持有界 join、stop-unknown、最后 pump 次序不变,不新增锁、epoch 或停止状态。

#### Scenario: 开放目标的组合批与原 branch
- **WHEN** A 的主 turn 开放且已有 queued 输入,调用方对 A 执行新 ID 的 interrupt_and_send
- **THEN** 新 input、stop、被停止 turn 的终态及原 queue 处置在同一 JSONL 行,新 input 保留 A 的 branchId 且不被同批 discard,随后按原收尾次序正常推进

#### Scenario: 新 branch 上重试旧 ID
- **WHEN** 已从 A rewind 到 B 且 B 活跃,调用方以 A 的旧 ID 与非法 branch/content/turn 重试
- **THEN** 当前 cancel/read 均通过时返回 A 的同一 Submission,任一拒绝/不明则拒绝交付,所有情况均无新增停止批且 B 不受影响

#### Scenario: 授权重入切换后的新接纳
- **WHEN** 新 ID 捕获 A,宿主 cancel 授权回调 rewind 到 B 并接纳 B 后返回
- **THEN** 外层返回 stale-branch 且不追加接纳或停止,B 保持活跃;显式旧 branch 同样不能转向 B

### Requirement: 显式 workflow 续行复用原提交与恢复边界

来源:[timeline-branches](../../../../openspec/specs/timeline-branches/spec.md)、[workflow-channel](../../../../openspec/specs/workflow-channel/spec.md) 与 [S3 续行设计](../../../../openspec/changes/rewrite-native-sdks/design-s3-integration.md#续行与控制的后续接线边界)。

`async Session.continue_workflow(*, request_id, branch_id)` SHALL 委托 `session/continuation.py` 的同步提交段,旧 requestId SHALL 先经当前 read 返回原 Submission。新 ID SHALL 仅用于 workflow;定位 SHALL 经 `core/conversation/inbox.deliver(NEXT_TURN)` 核对 current、真实 rewind receipt、branch.createdSeq、point 与 baseHead,且本 branch 无已接纳 input、head 仍等 baseHead。祖先集合 SHALL 由 `session/history.snapshot(branch_id, head=baseHead)` 给出;原输入 SHALL 以全物理 journal 首插序在快照键中取最后一项,不得用兄弟全卷最新 input 替代。staging SHALL 克隆原 checkpoint 的 state/saved/requests/investigations,保留旧条目与 conversationKey,并用 `util.ids.new_ref()` 保存 36 字符 scope。`records/checkpoint.scope_of` SHALL 优先显式 scope 再取 loop round;形状检查 SHALL 校验 scope 的长度与稳定标识字符。新 input SHALL 保留原 content、branchId 与 `continuation:{requestId,head}`;执行 SHALL 从 checkpoint 调 advance,不 initial 或重解析正文。

已采用调查 SHALL 沿同快照 History 以原 producer prepared/sources 复核当前 read;授权回调重入后 SHALL 在最终 append 前复查 branch/head/input slot。input 与 checkpoint SHALL 经既有 `Session.append` 同批附 node/head,append 成功后 apply、登记 Submission、按 wakeup 驱动,不增加 Lock、epoch 或 rollback。`Session._awaits_recovery` SHALL 只为 current branch 已接纳的 workflow input 登记恢复;未接纳的新分支 recover/query SHALL 不启动祖先。冷恢复 SHALL 沿同一 scope/acceptedAt 与原 attempt/call 事实保留额度;`records/checkpoint.investigation_turns` SHALL 仅解释同 submission、同 scoped conversationKey 的 answer 请求归属,供 investigation 模型 guard 与 `core/tool/batch._over_limit` 聚合同稳定调查的历次恢复 turn,排除祖先、其他稳定键、ask 和 summary。当前 WorkflowChannel 只声明 maxModelCalls/maxToolCalls;本项 SHALL NOT 增加 timeoutMs、deadline 或 maxTransitions 配置。

#### Scenario: 从 A3 显式续行并冷恢复
- **WHEN** A 在 A3 保存进度后推进 A4 结束,宿主 rewind A3 建 B 并以新 requestId 显式接纳,随后关闭并重开
- **THEN** B 从 A3 的原 state/saved 与已采用缓存推进,原 A 终态和身份不变;空 B 不恢复祖先,接纳后的 B 仅恢复自身,scope/acceptedAt 与同调查的已用模型/工具额度不重置

### Requirement: interactive/workflow view 派生当前分支摘要

来源:[timeline-branches](../../../../openspec/specs/timeline-branches/spec.md)「当前分支的会话摘要」。

`session/session.py` 的 `Session.view()` SHALL 在既有一次 `read` 授权之后,对 interactive/workflow 调用 [session/branch_view.py](../../../src/solaris_agent/session/branch_view.py),输入仅为已提交 `Journal.records.current` 与 session 已镜像的 `_inputs`/`_turns`。该 helper SHALL 保持输入字典的首次插入序,按原 `branchId` 精确筛选,不读取 History 祖先链,并复用既有 status 优先级。派生值仅作为该次 view 的输出,不重读或写入 Journal、不恢复或驱动执行;`session_view` 通用 surface 无需扩展。generation/loop 继续走原 status 投影,loop schedule `active` 留在其既有内层字段。

#### Scenario: 空 fork 与原输入结果分别读取
- **WHEN** 已完成 A 的 workflow 或 interactive session rewind 到一个没有本地 input 的 B,随后调用 `view()`
- **THEN** `branch_view` 从实际 current 与 `_inputs`/`_turns` 得到 B 的 open/active=false,返回独立 branch 副本;原 A 的 Submission 仍交付原终态,查询不追加、不恢复或驱动

#### Scenario: blocked 业务与本地收尾分开
- **WHEN** current branch 自己的输入或主 turn blocked,或已 cancelled 但本地任务仍在结算
- **THEN** 前者 view 的 active=true,后者按原业务终态 active=false;本地收尾仍由 `when_idle` 与 rewind 忙态判据解释,不形成第二份持久状态

### Requirement: rewind 固定目标读取授权与最终提交复查

来源:[timeline-branches](../../../../openspec/specs/timeline-branches/spec.md) 与 [S3 rewind 目标授权接线](../../../../openspec/changes/rewrite-native-sdks/design-s3-integration.md#rewind-目标授权接线)。

`session/branches.py` 的 `_operation` SHALL 以既有字符串类型检查与 `_OPERATION_ID.fullmatch` 落实[根 timeline-branches「分叉的持久原子性与幂等」](../../../../openspec/specs/timeline-branches/spec.md#requirement-分叉的持久原子性与幂等)的公开身份格式,覆盖完整 128 字符额度;检查 SHALL 保持在 rewind 授权、timeline 与回执读取之前,非法值沿既有 `ServiceError("invalid-request-id")` 返回 400 且零写入。内部回执键 SHALL 继续由 `rewind:` 拼接原 operationId,不扣除该前缀长度,不改变回执字段或版本。

`session/branches.py` 的 `rewind` SHALL 保留当前独立 rewind 授权,从完整 `checked_timeline` 定位 point,并在真实祖先链包含 `point.nodeId` 的已提交分支捕获 History snapshot;current 可达时 SHALL 优先使用 current,否则 SHALL 使用包含目标的实际分支链。快照 SHALL 固定 `head=point.nodeId`、祖先 seq 集合与本次物理上界,不得以当前 latest 正文替代目标。interactive SHALL 将该快照主 conversation 的 `conversation_messages` 交给 `history.authorize`;workflow SHALL 仅从该快照读取真实 checkpoint,按调查条目原 conversationKey 逐个调用同一 History 闭包,零调查仍 SHALL 检查 session read。原 preparedRef 的物化与 sources 解释 SHALL 复用 History 所有者,不得扫描全卷 call/source、改写继承身份或虚构 initial point。

宿主同步授权可重入,返回后实现 SHALL 在原同步提交段重新 `checked_timeline`,先重查 operationId:同参已完成 SHALL 返回原回执,异参 SHALL 冲突;新操作 SHALL 再比较完整 expected branch/head、point 与当前 open work,才调用原 `_commit` 一次 append/apply 四记录。原 operationId 同参重试 SHALL 也在原 point 的当前 read/source 权成立后交付,不得因后来 current 改变而再次切换。拒绝与无法确认授权 SHALL 零追加、不接纳 input、不派发模型或工具,不取消、恢复或等待;safe_points 分页、旧点资格与 open_work 计数 SHALL 保持原语义。

#### Scenario: 目标前缀与冻结兄弟来源
- **WHEN** A3 的真实 preparedRef/source 仍可读,A4 或其他分支材料已撤权,请求 rewind A3 或重试其原同参 operationId
- **THEN** 仅复核 A3 原 History 闭包并成功;A3 deny/unknown 则新操作与原回执均拒绝,日志字节、head、输入及模型调用数不变

#### Scenario: read 回调内另一操作先完成
- **WHEN** 固定目标后的 read 回调同步读取 view、提交另一个 rewind 或抢先完成同 operationId
- **THEN** 外层按最终已提交事实返回 stale-branch、同参原回执或异参冲突,不得用授权前 index/current 覆盖新 branch/head

### Requirement: Journal 是单写者提交与内存发布边界

> 来源:旧 native-runtime「日志单写者提交是发布边界」与「Python Journal 候选按写集验证受影响约束」的冷重放场景;改写(删除候选 root、写集热校验与线程追加语句;新树 Journal 只校验批次与逐行重放)。

存储引擎 SHALL 是每 session 一个追加式 JSONL 文件 `data_dir/<channel>/<sessionId>.jsonl`(`storage/journal.py`),每批一行 `{version:1, seq, changes}`,不引入数据库、独立索引文件或跨 session 日志。`Journal.append` SHALL 在写入前校验批次:变更 id 形状与批内唯一 → `invalid-change`,JSON 不可编码或含 NaN → `invalid-json`,单行超过 1 MiB → `record-too-large`;内部记录 id SHALL 是非空字符串,以 ASCII 字母数字起始,其余字符只允许 `[A-Za-z0-9_.:-]`,不另设长度上限,也不解释业务前缀;公开 requestId 的 128 字符上限 SHALL 留在入口 validator,内部命名空间不得缩短其可接纳范围(见[根 session-service「持久接纳」](../../../../openspec/specs/session-service/spec.md#requirement-持久接纳与原-id-去重));写入成功后才 SHALL 更新 `records` 与 `seq`;`write`/`flush`/`os.fsync` 任一失败 SHALL 置 faulted,并以 `storage-failed` 拒绝本次及全部后续 append。冷重放 SHALL 逐行校验 `version`、`seq` 从 1 连续与批次形状;完整区域内任何坏行(含中间坏行与 UTF-8 解码失败)SHALL 以 `corrupt-session` 拒绝且不修改文件;末行缺换行符时 SHALL 先按完整批次判据尝试保留并补写换行,解析失败才截断尾修。`session/session.py` SHALL 只在 append 返回后调用 `apply_batch`。

#### Scenario: 批次追加抛错
- **WHEN** 写入、刷新或 fsync 失败,或只完成部分追加
- **THEN** 不发布本批记录与序号,调用方得到 `storage-failed`,该 Journal 进入 faulted;后续 append 一律拒绝,不以旧内存快照继续确认成功

#### Scenario: 冷日志中间坏行
- **WHEN** 完整区域中间存在坏行,而其后还有合法行
- **THEN** 冷重放以 `corrupt-session` 拒绝整份日志,不跳过坏行、不按最终记录表掩盖中间损坏

#### Scenario: 内容完整但缺换行的尾行
- **WHEN** 末行可解析为下一个合法批次(version/seq/changes 形状成立)且只缺换行符
- **THEN** 补写换行并 fsync 保留该批次,不当作撕裂写入截断,已提交终态不重跑

### Requirement: 批次确认以落盘为前提

> 来源:旧 native-runtime「日志确认不依赖进程退出刷缓冲」;迁移(措辞按逐批 fsync 实现校准)。

`storage/journal.py` 的 `Journal.append` SHALL 在一次调用内完成 write → flush → `os.fsync`,只有 fsync 返回后才 SHALL 发布 `records`/`seq` 并让调用方确认;确认 SHALL NOT 依赖后续 `close()` 刷新用户态缓冲。尾修补换行的路径 SHALL 同样 fsync。该约束只声明"完整字节落盘后才发布",不扩大为跨主机、分布式文件系统或目录项元数据的一致性保证。

#### Scenario: 确认后直接终止进程
- **WHEN** 接纳或完成结果已交付给调用方,进程未执行 close 即被 SIGKILL
- **THEN** 新进程从原数据目录找到完整批次,原输入与已完成结果不丢失、不重跑

### Requirement: 数据卷由 POSIX 生命周期锁独占

> 来源:旧 native-runtime「可写数据卷由 OS 生命周期锁独占」;改写(新树在装配时取锁、只支持 POSIX、用进程内锚定代替 `_volumes` 登记,删除 Windows 分支)。

`AgentServer` SHALL 在装配时、打开任何 Journal 之前,对 data_dir 取得非阻塞独占锁(`storage/lock.py`):`<data_dir>/.solaris-agent.lock` 上的 `fcntl.flock(LOCK_EX | LOCK_NB)`。冲突 SHALL 以 `volume-already-open`/409 拒绝,details 为 `{"constraint":"storage-owner"}`;其他文件系统错误 SHALL 映射 `storage-failed`,不得伪装为卷冲突。锁 SHALL 持有到 `AgentServer.close()` 完成或进程退出;`AgentServer._owners` 在进程内锚定实例,SHALL NOT 依赖 GC 或 `__del__` 释放锁;锁文件 SHALL NOT 被 unlink。实现只支持 POSIX(模块级 `import fcntl`),不声明 Windows 支持,也不宣称跨主机或分布式文件系统语义。

#### Scenario: 第二个进程或符号链接别名
- **WHEN** 另一进程以原路径或 symlink 别名打开同一数据卷
- **THEN** 非阻塞失败并返回 `volume-already-open`/409,不读取、不修尾、不修改任何 Journal

#### Scenario: 正常关闭与异常退出
- **WHEN** owner 正常 `close()`、构造在取得锁后失败,或持锁进程被 SIGKILL
- **THEN** 锁由 close 或操作系统释放,锁文件保留;后续 owner 可取得锁并沿冷重放恢复原记录

### Requirement: 提交不可取消,关闭按序收尾

> 来源:旧 native-runtime「异步存储保留单写者发布所有权」;改写(新树无线程执行、无待定 Task、无存储锁,改为同步提交与关闭顺序约束)。

`Journal.append` 与 `apply_batch` SHALL 是同步调用,期间不产生可取消的挂起点,故已开始的批次 SHALL 完成或进入 faulted,不因调用方取消只写一半。`Session.close()` SHALL 依次撤销 loop 定时器、取消委派 child 驱动任务、取消在途 submission,并在有界期限内(`session/session.py` 的 `stop_wait`:剩余期限加 `STOP_WAIT_SECONDS`,无期限时只用固定宽限)等待结算;超出上界的 attempt SHALL 以 `failed/stop-unknown` 补记,随后在 `finally` 中关闭 Journal,并保留可恢复检查点(close 不写停止决定、不写终态)。`AgentServer.close()` SHALL 逐 session 独立收尾,单个 session 失败不阻止其余 session 与锁释放,最后置 closed、释放卷锁,再抛出首个失败;closed 后 `create_session` SHALL 返回 `server-closed`。

#### Scenario: 关闭与取消竞争
- **WHEN** 一批提交已开始,等待方被取消,随后 `Session.close()` 到达
- **THEN** 已开始的批次完成发布或进入 faulted,close 仍在 finally 中关闭 Journal 并让 server 释放卷锁,等待方得到同一收束原因的失败投影

#### Scenario: provider 忽略取消
- **WHEN** 在途 attempt 不响应取消并在期限加宽限后仍未结算
- **THEN** close 不再等待,该 attempt 记 `failed/stop-unknown`,输入保留原停止决定或可恢复检查点,关闭照常完成

### Requirement: 宿主 callable 的同步与协程边界

> 来源:旧 native-runtime「callable 与异步生命周期配合」;改写(按新树句柄、方法名改写,删除 `find_input().progress` 与 SSE 观察语句)。

`definitions/` 的 `initial`、`read_output`、`parse`、`to_model` SHALL 是同步函数;宿主工具的 `execute` 与 workflow 的 `advance` SHALL 允许同步或协程,由 `core/tool/dispatch.py` 的 `execute`、`core/execution/workflow/run.py` 统一等待;`authorize` 与 `resolve_credential` SHALL 是同步回调,其返回值按授权三态或凭证值直接使用,不做 await。`WorkflowContext` SHALL 只在本次 `advance` 调用内有效(`run.py` 每次调用后关闭句柄):`request(key, configuration, material?)` 返回已缓存或新采样的文本,`investigate(key, configuration, material?)` 返回调查候选,`save`/`finish` SHALL 在提交前复查停止、期限与当前执行授权。SDK 不为宿主回调提供线程卸载,回调与提交共享同一事件循环。

#### Scenario: advance 返回后继续使用句柄
- **WHEN** 宿主在 `advance` 返回后仍持有并调用原 `WorkflowContext`
- **THEN** 该调用以 `invalid-workflow-call` 拒绝,不提交检查点、不派发模型或工具

#### Scenario: 提交阶段前已生效的停止或到期
- **WHEN** 停止决定或期限在 `ctx.save`/`ctx.finish` 提交前生效,或当前执行授权不明
- **THEN** 该次阶段提交不越过已生效决定;授权不明落 blocked 检查点而非发布成功

### Requirement: 模型协议是可选依赖的异步适配边界

> 来源:旧 native-runtime「HTTP 和模型协议使用原生适配边界」;改写(HTTP/SSE 交付已出包,只保留模型协议适配;删除 ASGI/OpenAI SDK 叙述)。

模型接入 SHALL 经可注入的 `protocol` 完成(缺省 `llm.ChatCompletions`):一次逻辑调用 SHALL 只 `stream(request)` 一次,以异步迭代器产出 delta/usage/result 事件;`core/model/attempt.run_attempt` SHALL 只取最后一个 result 事件,并把流形状偏离、stop 不在 `stop|tools|length` 等失败归入 `ModelError`。真实发送所需的 `aiohttp` SHALL NOT 列入包运行依赖,只在 `llm/chat_completions.py` 的函数内导入;只安装默认依赖的宿主 SHALL 能装配 SDK 并以注入 protocol 执行。HTTP 服务、SSE、认证与部署不在本包内,本规格不为它们规定实现约束。

#### Scenario: 默认安装未装 aiohttp
- **WHEN** 宿主只安装包默认依赖,使用注入的 fake protocol 运行 generation 或工具流程
- **THEN** 装配、执行与恢复全部正常;只有实际调用默认 Chat Completions 发送时才需要宿主另行安装 aiohttp

#### Scenario: 自定义协议返回非法结果
- **WHEN** 注入 protocol 的 result 事件缺 `text`、`stop` 不在词表,或流在 result 前结束
- **THEN** attempt 以 `ModelError("invalid-stream")` 失败,输入按该 code 收束,不提交 succeeded attempt

### Requirement: 默认 Chat Completions 的连接与凭证归属

> 来源:旧 native-runtime「模型 HTTP 客户端有明确所有者」;改写(删除 core 许可与 `AgentServer` 关闭自建协议语句——新树无许可池,server 也不关闭协议)。

`llm/chat_completions.py` SHALL 在实例内惰性建立一个 `aiohttp.ClientSession`,配置 `TCPConnector(limit=0)`(不设总连接上限,不添加第二层并发限制)、`ClientTimeout(total=None)` 与 `DummyCookieJar`(不继承 cookie)。每个请求 SHALL 只发送自身凭证解析出的 header(`bearer` 或 `x-api-key`),不缓存或复用前一请求的认证头。响应 SHALL 在成功、失败和取消时由 `async with` 释放。`close()` SHALL 幂等,并发调用等待同一关闭任务(`asyncio.shield`),关闭后 `stream` SHALL 以 `ModelError("protocol-closed")` 拒绝。协议实例由装配方拥有:`AgentServer` 只持有引用并传给 session,不在 `close()` 中关闭;注入协议的关闭由宿主负责。

#### Scenario: 多请求使用不同凭证
- **WHEN** 同一协议实例先后或并发处理不同 BYOK 请求
- **THEN** 传输连接可复用,每次只发送自身凭证的 header,不继承前一请求的认证头或 cookie

#### Scenario: 并发关闭协议
- **WHEN** 多个调用同时关闭同一协议实例
- **THEN** 它们等待同一关闭任务、底层 session 只关闭一次,重复调用不抛错

### Requirement: 协议解码分离正文与推理

> 来源:旧 native-runtime「推理文本按类型流出并随响应保存」;改写(删除 SSE delta、partials、`Session.response` 与 HTTP 读取;新树不持久化 reasoning blocks)。

`llm/chat_completions.py` SHALL 把 `delta.content` 与 `delta.reasoning_content` 解码为有序 `text`/`reasoning` blocks:同帧正文先于推理,相邻同类 block 合并,result 的 `text` 只含正文;summary、signature、encrypted 等其他 provider 字段 SHALL NOT 被猜成文本。已持久 assistant 消息与后续请求 payload SHALL 只携带正文文本(`core/conversation/main.py` 的消息记录无 blocks 字段),后续轮次不回送推理。正文与推理 SHALL 共同受单响应 512 KiB 上限,超出即 `ModelError("model-output-too-large")`。

#### Scenario: 混合正文与推理流
- **WHEN** provider 在分片或同一帧内交错发送 `content` 与 `reasoning_content`
- **THEN** result 的 blocks 按到达顺序保留两类内容,`text` 只含正文,写入历史与下一轮 wire 的 assistant 内容也只有正文

#### Scenario: 单帧同时包含正文与推理
- **WHEN** 同一 delta 同时带 `content` 与 `reasoning_content`
- **THEN** 正文 block 先于推理 block,顺序在 blocks 与 `text` 中一致

### Requirement: session 记录绑定 channel 与 owner,重开不自动恢复

> 来源:旧 native-runtime「session 按 channel 绑定实现并显式 rebind」与「session metadata 与静止删除」的打开语义;改写(新树无 rebind、metadata、list/delete,只保留绑定核对与显式恢复)。

`AgentServer.create_session(channel, session_id, principal)` SHALL 按 `(channel, session_id)` 幂等,并把 session 映射到 `data_dir/<channel>/<sessionId>.jsonl`。重开已有日志时,`server/agent_server.py` 的 `_verify_logged` SHALL 要求持久 `session` 记录的 `channel` 与请求一致(不一致 → `corrupt-session`/503),并按 `{namespace, id}` 核对 owner(不一致 → `forbidden`/403,不泄露是否存在;无 owner 的旧记录不声明归属,保持可重开)。`create_session` SHALL NOT 自动恢复或派发工作;只有宿主显式调用 `AgentServer.recover()` 才收尾未终态 input(workflow 以检查点为锚续行、loop 重算下一时点、interactive 以 `result-unknown` 收尾或续跑队首)。

#### Scenario: 错放日志或 channel 不一致
- **WHEN** 请求的 channel 名与日志中 `session` 记录不一致
- **THEN** 以 `corrupt-session`/503 拒绝,该日志不进入 registry,句柄在抛出前释放

#### Scenario: 他人 owner 与冷重开
- **WHEN** 请求 principal 的 `{namespace, id}` 与持久 owner 不同,或 owner 与请求一致但上一进程已崩溃
- **THEN** 前者返回 `forbidden`/403 且不透露存在性;后者重放成功后不自动派发,等宿主显式 `recover()`

### Requirement: 调查候选复用原工具与检查点记录

> 来源:旧 native-runtime「Python 调查候选沿原记录交付」;改写(按新树 `ctx.investigate`、`commit_candidate` 与 `records/checkpoint` 落点改写,删除独立重放校验叙述)。

调查 SHALL 由 `core/execution/workflow/investigation.py` 在隔离 conversation 上运行,复用 `core/tool/batch.py` 的授权、证据与配对链;成功 SHALL 只能来自通过配置 `end` schema 校验的 standalone end 调用,候选 SHALL 写回 `records/checkpoint.py` 的 `investigations[key]`,并与 conversation 记录、turn 闭合同批提交,不建立第二份候选账本。配置未声明 `end` schema 时 SHALL 在模型调用前以 `missing-end-schema` 拒绝。模型以普通文本停止时 SHALL 把原文与 `core/tool/end.FEEDBACK` 反馈同批写入历史后继续循环,不据此判成功。`commit_candidate` SHALL 拒绝改写非 active 的调查条目;冷重放 SHALL 校验检查点形状、调查 conversation 记录键与配置/turn 一致性,偏离即 `corrupt-session`。

#### Scenario: 恢复到已提交 end 但检查点未推进
- **WHEN** end 证据、回执与调查终态已提交,父 `advance` 尚未保存下一检查点,进程重启
- **THEN** 重放按 conversation 记录键重建主动调查并复用已提交 end 事实继续收尾,不重新采样、不生成第二个候选

#### Scenario: 普通文本停止
- **WHEN** 调查原请求保存 `stop=stop` 且没有工具调用
- **THEN** 同批写入非空 assistant 正文与固定反馈,原 result 保留,循环继续;恢复不重复反馈、不重做成功工具

### Requirement: 已提交工具事实的只读投影

> 来源:旧 native-runtime「Python 已提交工具事实是只读投影」;改写(新树只在 `WorkflowContext` 暴露,interactive 事实查询与 `Session.tool_facts` 未实现)。

`WorkflowContext.tool_facts(callRef)` 与 `read_tool_value(callRef)` SHALL 从已提交 call 记录投影 `{callRef, name, status, prepared, error}` 与证据原值,不保存历史快照、不修改记录、不触发恢复。两者 SHALL 先核对本 submission 树(call 及其 turn 的 `requestId` 等于本次输入),或通过 session 的 `_history_snapshot(branch_id, head=continuation.head)` 核对显式继承固定前缀中的原 call+turn。前缀保留原 requestId/turn/callRef,未进入该前缀的兄弟事实 SHALL 以 `invalid-workflow-call` 拒绝且不发起授权。归属成立后 SHALL 以 `session/session.py` 的 `check_tool("read", tool)` 发一次带原 producer `prepared` 与该工具声明 `sources` 的授权;引用化 prepared 参数 SHALL 经原 evidence 读取还原用于授权,事实投影仍保留有界引用。大值 SHALL 继续走 `core/tool/evidence.py` 的 artifact 机制,不在事实投影里展开。

#### Scenario: 重启后读取原事实与证据
- **WHEN** 宿主持有本输入的 callRef,在重启后读取事实或值片段
- **THEN** 公共方法按当前 read 授权返回有界字典,模型与工具调用次数不变

#### Scenario: 跨 submission 的 callRef
- **WHEN** 传入的 callRef 属于另一输入或另一调查
- **THEN** 立即 `invalid-workflow-call`,既不读取记录也不发起授权问询

### Requirement: 工具参数唯一持久与 artifact 引用

> 来源:旧 native-runtime「Python toolCalls 与原始参数共享响应 artifact」;改写(新树无 `responseRef`/response blocks 合并,改为 rawArguments 与 prepared 的引用化)。

rawArguments 序列化后超过 64 KiB 时,`core/tool/receipt.py` SHALL 把 assistant `toolCalls` 消息、call 记录与 attempt `toolCalls` 里的 `arguments` 统一替换为 `{"argumentsRef": sha256, "bytes": N}` 标记串,全文唯一副本 SHALL 写入内容寻址 artifact(`<sessionId>.artifacts/<sha256>.json`);prepared 快照超限同样引用化为 `{preparedRef, bytes}`。派发前 SHALL 预检原文与 prepared 序列化均不超过 1 MiB,超出即以 `tool-arguments-too-large` 收束该调用(`not-executed`,不写超限参数文件、不派发)。artifact 写入 SHALL 幂等并按 sha256 复核读取;`read_artifact` 分片 SHALL 在 UTF-8 字符边界前进,装不下完整字符时报 `invalid-arguments` 而非返回空分页。

#### Scenario: 超大参数只存一份
- **WHEN** 模型给出序列化后 490 KiB 的 rawArguments
- **THEN** assistant 消息、call 记录与 attempt toolCalls 只含同一标记串,artifact 中一份全文,`read_artifact` 可分片读回

#### Scenario: 超过 1 MiB 的参数
- **WHEN** 原文或 parse 后的 prepared 序列化超过 1 MiB
- **THEN** 该调用 `not-executed`/`tool-arguments-too-large`,不写参数文件、不调用宿主 execute

### Requirement: timeline 记录形状与可重建派生索引

> 来源:旧 native-runtime「Python timeline 版本与原子分叉」与「Python 可重建结构共享索引」;记录层 F9-1 提供下述形状与索引,session 的 S3 固定 History、safe_points 与 rewind 在上方对应约束接线。

`records/timeline.py` SHALL 定义 `node`/`branch`/`point`/`current` 四类记录的 journal 键、形状与修订 helper(`new_node`、`new_branch`、`with_head`、`freeze`、`new_point`、`new_current`)。`new_node` SHALL 要求 `parent.seq < seq` 并按 parent depth 推 depth(根为 1);`with_head` SHALL 拒绝为 frozen 分支移动 head;`new_point` SHALL 只接受词表内的 kind。`checked_timeline` SHALL 在冷重放校验这些形状与关系:node 的 parent 存在、seq 递增、depth 连续;branch 的 head/baseHead 存在、`createdSeq` 不早于 baseHead 的提交(与 head 的 seq 无大小关系:分叉提交可晚于所继承 head 的提交)、baseHead 在 head 的祖先链上;point 的 node 存在;current 指向未冻结分支且与其 head 一致。任何偏离 SHALL 以 `corrupt-session`/503 拒绝,成功时派生 `chain`(祖先链)与 `visible`(分支 head 的节点链与物理提交窗口)索引。索引 SHALL 无持久形态,由已提交记录重建且重建值相等;无 timeline 记录的线性 session SHALL 得到空索引并取线性默认(无 branchId、无上界),不虚构 main 分支。记录层的 safePoints 查询、rewind 命令、分支读路径与显式 continuation 由 `session/` 协调,续行落点见上方专门约束。

#### Scenario: 冷重放关系不成立
- **WHEN** 记录中 node 的 parent 缺失、`parent.seq` 不小于自身 seq、depth 不连续,或 point 指向不存在的 node
- **THEN** `checked_timeline` 以 `corrupt-session` 拒绝,不发布任何派生索引

#### Scenario: 同一批记录重建两次
- **WHEN** 对同一份已提交记录调用两次 `checked_timeline`
- **THEN** 两次的 `chain` 与 `visible` 相等,且数据卷内没有新增索引文件或原地修改的记录

### Requirement: 压缩记录与采用一次

> 来源:旧 native-runtime「Python 摘要候选基础与采用结果保持原记录」;改写(仅 F10-1 的记录与规则层已实现,候选账本与 full/hot/cold 一致性未实现)。

`core/context/compaction.py` SHALL 以 journal 键前缀保存 compaction 记录:`new_compaction` 写入闭合区间(`historyId`/`fromMessage`/`toMessage`/`from`/`to`)、摘要 request 与原来源;`previous` 滚动记录 SHALL 与原记录同起点且终点严格更晚;`adopted` SHALL 只允许为尚无 `replacement` 的记录补入一次字符串 replacement,二次采用 SHALL 以 `invalid-change` 拒绝;`checked_compactions` SHALL 在冷重放校验形状与滚动关系,偏离即 `corrupt-session`,并按摘要 `source` 索引记录(`replacement` 是同一记录的已采用结果)。压缩 SHALL NOT 修改前驱消息或删除原消息。

#### Scenario: 二次采用或改写已采用记录
- **WHEN** 一个已带 `replacement` 的记录被再次 `adopted`,或重放记录的滚动起点不同、终点不前移
- **THEN** 前者以 `invalid-change` 拒绝,后者以 `corrupt-session` 拒绝,原替换关系与已提交记录不变

### Requirement: 委派以显式载体与持久 ToolCall 推进

> 来源:旧 native-runtime「Python 父子 conversation 使用原持久执行边界」;改写(新树用显式载体对象取代 `ContextVar`,并删除许可池与出生权限快照语句)。

委派 SHALL 由 `core/conversation/delegation/` 以显式载体推进:interactive 主 turn 用 `Session`、调查用 `Investigation`、child 用 `Child` 作载体,各自携带 journal、conversation 记录键、turn 与授权事实,不依赖 `ContextVar` 或全局可变 current 指针。每个 child SHALL 由独立 `asyncio` 任务驱动;其 turn、conversation 记录、系统前缀、开口 material 与创建回执 SHALL 在同一批次原子提交,child 完成 SHALL 只能来自按 target `end` schema 校验的 standalone end。`ask` SHALL 以目标最近闭合边界的一条无工具请求采样(使用目标模型、记入发送方输入);`send` SHALL 以原 callRef 为稳定消息身份,把收件记录与 accepted 回执同批提交。材料交付 SHALL 经当前 read 授权复核(拒绝 → `conversation-forbidden`),工具面 SHALL 按 target 配置解析,不继承父 conversation 的当前集合。

#### Scenario: 目标采样或收尾期间收到 send
- **WHEN** sender 在目标模型采样或终态提交期间发送内部消息
- **THEN** 收件记录与 accepted 回执同批保存,不被旧 conversation 快照覆盖,目标下一轮按接纳顺序消费

#### Scenario: 目标已终结时 send
- **WHEN** send 的目标 conversation 已收尾
- **THEN** 以 `target-finished` 失败回执落地,不写收件事实、不唤醒等待者

### Requirement: 同树等待从原 ToolCall 派生无环依赖

> 来源:旧 native-runtime「Python 同树 conversation 等待从原 ToolCall 派生无环依赖」;改写(新树 call 记录无 attempts 计数,接纳即记 running,首次挂起不再单独记账)。

`core/conversation/delegation/wait_graph.py` SHALL 从已提交事实派生等待依赖:未终结 child 的隐式父⇒子 join 边,以及已接纳未解除的 `conversation_observe(wait=true)` 显式边。`observe` SHALL 先按序判定隐式收尾(已有未消费消息 → `message`;任一目标已终结 → `completed`),否则把原 call 持久接纳为 running,再在串行提交边界做环检测;候选目标沿依赖图可达 caller(含 caller 自身)时 SHALL 返回 `failed` 回执 `wait-deadlock`,details 为 `{constraint:"wait-cycle", conversationId, targetConversationId}`,不停止目标、不新建等待记录或任务。唤醒 SHALL 是纯通知后复查已提交事实(wait-any);`wait_graph.ready_to_finish` SHALL 在父对话成功提交前先消费已接纳消息,再等待本 turn 全部 child 终态。恢复 SHALL 只对挂起在已接纳 observe 等待上的对话从原 running ToolCall 续等,其余中断点以 `result-unknown` 收束并级联后代。

#### Scenario: 并发互等与隐式 join
- **WHEN** 同树兄弟并发互等、形成多级等待环、caller 等待自身或祖先,或某个 wait 已有 message/终态
- **THEN** 串行接纳至多一侧,成环候选作为普通工具失败返回 `wait-deadlock` 与 cycle 详情;已有 message/终态按即时回执返回,不留陈旧等待边

#### Scenario: 恢复时原调用仍 running
- **WHEN** 服务关闭后由宿主显式恢复,原 call 仍挂在已接纳 observe 等待上
- **THEN** 从原 ToolCall 重建同一等待,不重跑已完成模型轮、不重复采样、不创建新等待任务

### Requirement: 错误映射与细节边界

> 来源:旧 native-runtime「Python 服务错误细节沿既有结果通路持久化」+ 新增的 code→status 表约束;改写(删除 HTTP 错误体、SSE `result.error` 与 `find_input` 投影)。

`errors/service_error.py` SHALL 以 `ServiceError(code, status?, details?)` 表达公开失败:`status` 缺省取自 `util/codes.py` 的 `ERROR_STATUS`,未登记 code 回落 400;`details` SHALL 只接受 JSON object,否则立即 `TypeError`。授权回调三态 SHALL 固定映射:`True` 放行、`False` → `forbidden`/403、其他值 → `authorization-unavailable`/503;`execute` 的授权不明 SHALL 只把该 call 收束为 `not-executed` 并落 blocked 检查点,不判 turn 失败。模型协议失败 SHALL 使用 `errors/model_error.ModelError` 的分类,不与服务错误码混用。工具失败的 call `error` SHALL 为 `{code, message}`;委派系统工具的失败 MAY 追加 `details`,并同时出现在回执文本与 call 记录中。回执与投影 SHALL NOT 复制工具参数、结果原值或异常路径,`forbidden` 不得泄露目标存在性。

#### Scenario: 错误码与细节形状
- **WHEN** 抛出未在 `ERROR_STATUS` 登记的 code,或给 `details` 传入非 object
- **THEN** 前者取 400,后者在构造处抛 `TypeError`,不写任何记录

#### Scenario: 工具授权拒绝
- **WHEN** 用户工具派发的授权返回 `False`,或 `ServiceError` 携带 `details` 由委派工具产生
- **THEN** 前者回执 `forbidden` 且零外部调用;后者回执文本与 call 记录都带同一 `details`,都不含工具参数或结果原值

### Requirement: 持久时间戳为 ISO-8601 UTC,按解析比较

> 来源:新增(A2;三语言同文,仅精度与时区后缀由本语言自定义)。

SDK SHALL 以 ISO-8601 UTC 文本保存全部持久时间戳(记录 `createdAt`/`startedAt`/`finishedAt`/`deadlineAt`/`scheduledAt`/`nextAt` 等),时区为 UTC。小数位精度与时区后缀的具体拼写 SHALL 由本语言实现决定,不属于共同契约。跨语言或跨进程比较时间戳 SHALL 先按 ISO-8601 解析为瞬时再比较,不得依赖字符串字典序、固定宽度或后缀拼写。

本语言实现:Python 使用 `datetime.now(timezone.utc).isoformat()`,有微秒时输出 6 位小数、微秒为零时省略小数部分,后缀固定为 `+00:00`;期限与时点判定经 `util/time.py` 的 `parse`/`epoch_ms`/`seconds_until`/`expired`,生成经 `now`/`iso_at`/`deadline_after`;`records/loop.py` 的固定时点算术以 `epoch_ms`/`iso_at` 换算,不比较原始字符串。

#### Scenario: 同一时点的不同拼写
- **WHEN** 比较 `2026-11-03T12:00:00+00:00`、`2026-11-03T12:00:00.000000+00:00` 与 `2026-11-03T12:00:00Z` 三种持久时间戳
- **THEN** 三者解析为同一瞬时并判等;实现不得以字典序比较,因为字典序会把同一瞬时判出先后

#### Scenario: 跨重启的期限判定
- **WHEN** 持久期限由本进程写入、由重启后的进程读取,或同一 session 内混用带小数与不带小数的时刻
- **THEN** `seconds_until`/`expired` 按解析瞬时判定,过期输入按 `deadline` 收尾,不因写法差异误判

### Requirement: 打包与依赖边界

> 来源:新增(重写后零运行依赖、aiohttp 可选、prompts 资产随包分发)。

`pyproject.toml` SHALL 声明 `requires-python = ">=3.12"`、`dependencies = []`,dev extra 只含 `pytest`;运行期第三方依赖 SHALL NOT 进入包依赖,`aiohttp` 只在默认模型协议的真实发送路径内导入。`solaris_agent.core.prompts` 的 Markdown 资产 SHALL 通过 `[tool.setuptools.package-data]` 随包分发,并在运行时按包内相对路径读取(`core/context/messages.py`、`core/context/compaction.py` 在模块加载时读入)。包 SHALL 是 src 布局的纯 Python 实现,不含编译扩展或数据库引擎。

#### Scenario: 全新环境安装
- **WHEN** 在干净环境安装该包并 `import solaris_agent`
- **THEN** `__all__` 九个名字可用,`baseline.md` 与 `compaction/summary.md` 可按包内路径读入;真实模型调用前仍需宿主安装 aiohttp

#### Scenario: 缺失包数据
- **WHEN** 安装产物遗漏 prompts 资产
- **THEN** 导入即失败并暴露缺失路径,不会以空提示词继续装配

### Requirement: 固定快照的闭合 step 解释归 records

来源:[S4 闭合 step 设计](../../../../openspec/changes/rewrite-native-sdks/design-s4-closure.md)「事实归属与纯函数接口」。本项仅规定 Python records 解释接口,不代表压缩执行接线或完整 S4 已交付。

`records/closure.py` SHALL 提供 `closed_step_ends(records, conversation_key, messages) -> tuple[int, ...]`。入参 SHALL 为同一固定历史版本的 records dict 与已校验、按物理 index 排序的原始消息,dict SHALL 保持 Journal 物理首插序。实现 SHALL 沿该顺序为目标 conversation 的各 turn 保留最近的 answer 请求,在对应 `message:<conversationId>:<index>` 的 assistant 首次插入位置确定归属;summary、ask、其它 conversation 或 turn SHALL NOT 覆盖该关联,没有 assistant 的请求 SHALL NOT 产生 step。每个准备位置至多一次 replacement,`replaces` SHALL 与原请求共用逻辑请求族,不增加替换图或持久 step 记录。

每个 step SHALL 独立检查该请求族全部 attempt 是否仍有 pending,以及工具声明与回执是否以同 turn、callRef 和原 provider callId 配对;后续或兄弟请求、summary 与 ask 的 pending SHALL NOT 使早先 step 重新开放。错配回执 SHALL 沿既有 `corrupt-session`/503 拒绝。无工具的闭合结束位置 SHALL 为 assistant.index+1,工具批 SHALL 为最后一个匹配回执.index+1;未配对或没有 answer 归属的 assistant SHALL 保持开放,结果 SHALL NOT 越过首个开放决策。物理下标 SHALL 保留分支过滤后的间隙,不得按消息列表位置重新编号。解释 SHALL 只读入参,不读取 Session、不依赖 core、不做 I/O 或授权、不修改消息或维护第二份运行态/持久索引。

#### Scenario: 同一 running turn 中已有闭合工具轮次
- **WHEN** 固定快照中同一 running turn 的较早 answer 已有 assistant 与全部匹配回执,较晚 answer 自己仍有 pending attempt 或未配对调用
- **THEN** `closed_step_ends` 返回早先轮次的物理结束位置,不等待 turn 终态,也不越过较晚开放 step

#### Scenario: 首插序与冷重放保持闭合结果
- **WHEN** 非字典序 request id 的记录经真实 Journal 追加、旧 attempt 终态修订,再固定同一上界并冷重开
- **THEN** 实时与冷重开的 records 首插序及闭合结果相等,后来兄弟后缀不改变旧快照;调用不增加日志、不改 records 或原始消息

### Requirement: 闭合 step 压缩消费固定原文与当前来源权

来源:[共同工具会话合同](../../../../openspec/specs/tool-conversations/spec.md)与[S4 接线设计](../../../../openspec/changes/rewrite-native-sdks/design-s4-closure.md)。interactive 主轮、workflow 调查和 loop 轮内调查 SHALL 通过既有 `run_round` 消费同一 History snapshot 的闭合 step 结束位置,不等待整个 turn 终态。context SHALL 只负责物理选区、预算与摘要投影;旧冻结请求、原始消息和 provider 工具配对 SHALL 保持原身份。摘要 start 与采用 SHALL 各由现有业务提交边界整批持久化。

合法摘要返回后,execution SHALL 先尊重已保存的停止与关闭及原绝对期限,再复核当前 execute 权并调用 History 准备结果的 `recheck()` 复核原 snapshot/original 的当前来源读取权;授权回调后最终采用仍复核停止/关闭/期限。关闭期间放弃摘要 SHALL 沿原取消路径保留恢复检查点,不得返回原超预算请求令调用方误写预算失败。摘要两次派发 SHALL 分别写编号1/2的pending和终态,不得覆盖首个attempt或丢失其费用事实。该端口 SHALL 捕获原准备版本,不读取 latest 或将摘要文本作为授权依据;execution SHALL NOT 为此反向导入 session。冻结 ask SHALL 保存私有 `historyUntilCommit`,来源读取 SHALL 按所选路径的原上界还原采用版本与原消息,后续滚动采用或新来源不得扩大旧 ask 的读取闭包。

#### Scenario: 长调查中的闭合前缀进入摘要
- **WHEN** 同一 running turn 已完成多个工具 step,后续 answer 输入超过预算且存在满足近期原文预算的闭合前缀
- **THEN** 摘要不带工具,继承原请求模型、执行归属与期限,采用后的 answer 继续调查;工具不重做,原始消息与旧冻结请求不改写

#### Scenario: 摘要等待期间撤销原来源读取权
- **WHEN** 摘要返回合法候选前宿主撤销原工具来源 read 权,且原输入尚未停止
- **THEN** 当前来源复查拒绝采用与后续 answer 派发,摘要 attempt 已确认的结果及费用事实仍保存;若输入已取消则停止优先,不再触发来源读取

#### Scenario: 滚动采用之后读取旧 ask
- **WHEN** ask 冻结后目标又产生新来源并采用覆盖更大范围的摘要,随后实时或冷重开读取原 ask 回执
- **THEN** 读取按原 `historyUntilCommit` 的采用版本还原来源,原来源撤权仍拒绝,仅后来来源撤权不影响旧 ask,读取不追加日志
