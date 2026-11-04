# native-runtime Specification

## Purpose

规定 Solaris Python SDK 的原生实现边界，使共同执行合同落在 Python 的数据对象、可调用对象、协作式异步任务和日志提交上。公开行为分别引用根 [multilanguage-sdk](../../../../openspec/specs/multilanguage-sdk/spec.md)、[session-service](../../../../openspec/specs/session-service/spec.md)、[generation-channel](../../../../openspec/specs/generation-channel/spec.md)、[workflow-channel](../../../../openspec/specs/workflow-channel/spec.md)、[interactive-channel](../../../../openspec/specs/interactive-channel/spec.md)、[loop-channel](../../../../openspec/specs/loop-channel/spec.md)、[tool-conversations](../../../../openspec/specs/tool-conversations/spec.md) 与 [session-configuration](../../../../openspec/specs/session-configuration/spec.md)。本规格不另行定义这些行为。

## Requirements

### Requirement: JSON 定义与 Python 回调分离

Python SDK SHALL 以 `Channel`、`Tool` dataclass 和普通定义函数装配运行时，将可持久化配置与部署 callable 分离。SDK 方法及 Python 参数 SHALL 使用 `snake_case`，共享 JSON 与 HTTP 字段保留共同拼写。恢复 SHALL 根据保存的配置和实现摘要使用宿主提供的代码，不序列化函数或 Python 对象图。

#### Scenario: 部署回调不能随记录恢复
- **WHEN** session 被重新打开，原实现摘要对应的部署代码不可用
- **THEN** 日志仍可投影已保存事实；执行沿共享恢复合同阻塞，不从持久数据反序列化或猜测替代函数

### Requirement: Python SDK 公开边界与装配隔离

Python SDK SHALL 以工厂、session/submission/workflow 操作及明确适配入口提供公开调用面；`AgentServer` 的运行态、装配映射和生命周期辅助 SHALL 使用单下划线私有命名约定。server 构造 SHALL 独立复制 channel 配置、tool spec 与 provider JSON，工具参数校验器 SHALL 不与公开 spec 共享可变 schema。SDK 不得声称能隔离或复制宿主回调闭包；实现代码及其摘要仍由宿主负责。该边界不构成 Python 反射机制下的安全沙箱。

#### Scenario: 宿主修改已传入的定义对象
- **WHEN** channel/tool/provider 对象已交给 server 构造，宿主随后修改原 JSON 定义
- **THEN** 已装配实例与持久快照仍使用构造时复制的定义

#### Scenario: 修改公开工具 spec 的 schema
- **WHEN** 宿主修改 `Tool.spec` 中的参数 schema
- **THEN** 已创建工具的参数 validator 保持其独立 schema，不随公开 spec 的嵌套可变对象变化

### Requirement: 注册工具受 channel 与 conversation 上限约束

Python `AgentServer` SHALL 通过 `registered_tools` 接收普通 `Tool` 定义；按需的 MCP 适配器 SHALL 将远端工具转换为同一普通工具定义后注册，不成为默认依赖。`Channel.tools` SHALL 限定该 channel 可供 conversation 使用的用户工具；省略该字段表示空工具上限，被注册但不在 channel 上限内的工具不可由该 channel 执行。interactive `conversation.tools` 和 workflow/loop 各 configuration 的 `tools` 省略时 SHALL 使用 channel 上限，显式列表（包括空列表）SHALL 与 channel 上限相交。运行时 configuration 选择 SHALL 只能进一步收紧该 conversation 的有效工具；授权拒绝的工具不会进入可执行集合。generation 与直接 workflow `request()` 不提供工具循环。

#### Scenario: 注册表与各层工具选择
- **WHEN** server 注册了额外工具，channel 限制工具上限，conversation/configuration 或输入选择继续收紧工具集合
- **THEN** 未在 channel 上限内的注册工具不可用；未显式收紧的层沿用上一层集合，显式选择不扩展上一层权限

### Requirement: 单事件循环拥有执行状态

同一 `AgentServer` 及其句柄 SHALL 由一个 `asyncio` 事件循环使用。session 持久状态变更 SHALL 通过本 session 的 `asyncio.Lock` 串行取得所有权，在锁内复查执行资格和当前记录再构造批次；文件操作在线程完成，records/seq、faulted 与观察器仍由事件循环发布。授权、模型、工具和部署回调的外部等待不得持存储锁；存储 `await` 返回后改变 ready、调度或派发前 SHALL 再检查原 epoch 与关闭状态。运行时以 `Task`、`Event`、epoch 和 workflow revision 管理执行与失效，以 `Semaphore` 限制请求及工具容量。

#### Scenario: 授权挂起期间关闭或竞争创建
- **WHEN** 一个调用等待授权，另一个调用先关闭执行资格或占用 workflow active slot
- **THEN** 原调用返回后复查 epoch、当前记录及 active slot，不能以挂起前状态启动或提交新的工作

### Requirement: 日志单写者提交是发布边界

Python Journal SHALL 在事件循环校验并编码候选 JSONL 批次，由存储所有者在线程追加完整字节，再回到事件循环一次发布内存记录表和序号；线程不得修改公开记录投影或观察队列。回放与修复在线程构造独立快照，再由事件循环安装。读打开保留末尾半行，显式可写恢复才修复尾部；写入不明进入 faulted，不能继续依赖旧内存派发。Journal 单写者发布边界本身不协调多个 Journal 实例；`AgentServer` 通过独立的数据卷 OS 生命周期锁阻止同一主机内另一个 server 进程同时打开该卷。该设计不宣称具备逐提交 `fsync`、跨主机分布式锁或消除 GIL/同步校验 CPU 成本。

#### Scenario: 批次追加抛错
- **WHEN** Journal 写入失败或只完成部分追加
- **THEN** 不发布候选记录表，session 停止派发；重新打开后以完整日志批次确定事实，不能沿旧对象继续确认成功

### Requirement: callable 与异步生命周期配合

输入解析、输入渲染、输出校验、workflow initial/progress 及工具参数解析 SHALL 是同步且无外部副作用的部署函数。需要等待的授权、凭证解析、工具执行和 workflow advance SHALL 通过运行时已有的可等待调用路径接入；宿主 SHALL 避免在事件循环内执行阻塞的外部 I/O。`WorkflowContext.request()` / `investigate()` SHALL 返回字典；返回 `status="working"` 后宿主的 `advance()` 结束当前调用，不提交新检查点，运行时等待原请求/调查并在完成后重新进入同一检查点。`progress(checkpoint)` SHALL 只构造已提交 checkpoint 的公开进度投影，`Session.find_input()` 在终态输入中也保留最后一次已提交 progress。`Submission.wait()` SHALL 观察原 input 终态；取消等待或关闭 SSE 观察只结束观察，不触发业务 abort。关闭与恢复 SHALL 使用现有任务、停止信号和失效检查完成，不依赖重新登录或读取触发执行。

#### Scenario: workflow 已完成本次阶段提交
- **WHEN** advance 已调用 save 或 finish，随后仍尝试通过旧 context 创建调用
- **THEN** context 的 changed/revision/epoch 检查拒绝旧调用，不创建没有有效阶段归属的请求

### Requirement: HTTP 和模型协议使用原生适配边界

Python HTTP SHALL 使用 `aiohttp.web.Application` 将共享资源转发到同一 SDK。`watch()` SHALL 以异步生成器交付事件，关闭生成器时释放观察器；HTTP SSE 连接管理及认证不接管业务执行。模型适配 SHALL 接收冻结请求并通过 `stream(request)` 异步迭代器返回协议事件，attempt 和期限归 core 管理。当前默认适配器为 aiohttp 上的 Chat Completions 实现，不声明 ASGI 或官方 OpenAI SDK 已接入。

#### Scenario: HTTP 观察连接断开
- **WHEN** SSE 客户端断开或取消本地观察任务
- **THEN** 适配器关闭事件生成器并清理连接任务，业务继续按 session 的已保存状态运行

### Requirement: MCP 按需装配

Python MCP SHALL 通过可选 extra 与独立 `define_mcp_tool` 入口装配，使用 MCP 官方客户端及异步上下文管理连接。默认 SDK 导入不得要求安装 MCP；MCP 绑定 SHALL 保留固定工具定义、当前凭证和原工具调用期限的边界。

#### Scenario: 没有安装 MCP extra
- **WHEN** 宿主只安装默认依赖并使用 generation 或 native tool
- **THEN** SDK 正常装配；只有实际绑定 MCP 工具时才需要其可选客户端依赖

### Requirement: Python 调查候选沿原记录交付

Python SHALL 以 configuration 的 `end` JSON schema 装配本机结束工具，并使用原 asyncio 工具执行和持久化提交路径实现根 [workflow-channel](../../../../openspec/specs/workflow-channel/spec.md) 的调查完成合同。`WorkflowContext.investigate()` SHALL 以字典返回调查 ref、成功 end callRef 和 ToolValue 候选；无工具 request 保留文本结果。候选不得另建账本。重放校验 SHALL 验证终态引用的 call 属于相同调查、turn 和 submission，并有非错误证据及成功配对。

#### Scenario: Python 恢复至原调查结束边界
- **WHEN** end 证据、配对或调查终态已经追加，父 advance 尚未保存下一检查点
- **THEN** 原 asyncio 状态机复用这些记录继续收尾及候选交付，不重新调用模型或创建另一个候选提交

#### Scenario: Python 调查正常文本停止后有限纠正
- **WHEN** workflow 或 loop 调查的原请求保存 `stop=stop` 且没有工具调用的完整结果
- **THEN** 在同一存储锁内复查原 request、turn、当前执行资格、停止和调查期限，将非空 assistant 正文、固定 system 反馈及消费原请求位置同批追加；原 result 保留，恢复不重复反馈、不重做成功工具，后续采样沿原额度和期限继续，反馈可进入原阻塞压缩路径

### Requirement: Python 已提交工具事实是只读投影

Python SHALL 提供 `Session.tool_facts()`、`Session.read_tool_value()` 及绑定当前输入的 WorkflowContext 委托，实现根 [tool-conversations](../../../../openspec/specs/tool-conversations/spec.md) 的已提交事实合同。投影 SHALL 使用原闭合 call 的稳定 commitSeq 与 JSON 字典，不保存历史快照。参数和证据大值 SHALL 使用原 artifacts 机制，UTF-8 分片不切开字符。读取授权 SHALL 独立检查知识来源及每个工具自己的来源和验证参数，不能调用执行授权或隐式 resume。

#### Scenario: 终态 session 只读打开
- **WHEN** 宿主持有调查 ref 和原 request ID，在重启后读取固定边界的事实或值片段
- **THEN** 公共方法按当前 read 权返回有界字典，模型与工具调用次数不变；跨 submission 引用被拒绝

### Requirement: Python toolCalls 与原始参数共享响应 artifact

Python SHALL 将有序 response blocks 及存在时的原 provider toolCalls 编码到同一 `resultBody` artifact。Journal 的 request result、assistant history 和 call 记录 SHALL 分别省略可由原 `responseRef`、provider call ID 还原的重复 blocks/toolCalls/arguments；logical Records 仍在内存中保持完整。assistant `responseRef` 和 call 的 `responseRef` SHALL 指向含该调用的原 request，按 conversation、turn、submission、name、provider ID 与原始 arguments 校验配对，不能依据当前 main turn 或同值参数替代。普通 stop 响应不增加空 toolCalls。冷重放 SHALL 在完整候选校验前还原逻辑结构；已有 `prepared`/`preparedArtifact` 时恢复直接复用，不能再次调用 `parse_arguments`。大解析参数复用既有 artifacts 和事实分片；准备参数文件的 I/O 失败 SHALL 保存 `storage-failed` 与 `not-executed`，不派发工具。

#### Scenario: 纯工具响应和已解析参数冷恢复
- **WHEN** assistant 响应没有正文但含 toolCalls，原始参数先被解析并保存为大值 artifact，之后服务关闭
- **THEN** 日志只保留响应及参数 artifact 引用，冷恢复还原原 provider 调用并沿用已解析参数，不重采样已完成响应或重新解析参数

### Requirement: 日志确认不依赖进程退出刷缓冲

Python Journal SHALL 在完整批次已交给操作系统后才发布内存记录及确认成功，不能依赖后续 close 刷新 Python 用户态缓冲。该约束保持完整字节追加后才发布，不扩大为断电 fsync 保证。

#### Scenario: 确认后直接终止进程
- **WHEN** 接纳或完成结果已交付，进程没有执行 close 即被 SIGKILL
- **THEN** 新进程从原数据目录找到完整确认批次，原输入和已完成结果不丢失

### Requirement: 模型 HTTP 客户端有明确所有者

Python 默认 ChatCompletions SHALL 在实例内复用 aiohttp ClientSession，逐请求提供凭证与 headers，响应在成功、失败及取消时释放。派发容量 SHALL 由 core 现有许可管理，连接池不得添加另一层总并发限制。AgentServer SHALL 在本地执行清理后关闭自建协议，注入协议由宿主关闭。关闭开始后不得通过旧协议重开连接。

#### Scenario: 多请求使用不同凭证
- **WHEN** 同一协议先后或并发处理不同 BYOK 请求
- **THEN** 可复用传输连接，每次只发送自身凭证，不能继承前一请求认证 header 或 cookie

#### Scenario: core 关闭并发与注入协议
- **WHEN** 多个调用同时关闭 core
- **THEN** 等待同一清理结果，自建协议关闭一次；注入协议仍由宿主管理

#### Scenario: core 容量超过 aiohttp 默认连接数
- **WHEN** 当前有效调用数量超过 100 且均已取得 core 许可
- **THEN** 协议可派发全部请求，不在默认连接总上限处另行排队

### Requirement: 异步存储保留单写者发布所有权

Python 文件操作 SHALL 使用标准库线程执行，存储所有者持有待定 Task 直到确认写入并完成 loop 发布或故障阻断；取消等待者不能取消该 Task、提前释放存储锁或使已写批次丢失。close SHALL 先使执行资格失效，再等待在途加载、修复、追加及附件 I/O 和临界区退出，最后关闭 Journal 并释放卷。异步工厂 SHALL 仅在线程准备目录，运行态和卷登记在事件循环一次完成。

#### Scenario: 写入挂起期间停止和关闭
- **WHEN** 一个批次已取得存储所有权，等待者多次取消，业务 abort 与 core.close 随后到达
- **THEN** 已取得所有权的批次按序完成发布或故障；等锁调用复查当前状态，close 等待待定写入且不能提前释放卷，不因旧资格检查复活执行

#### Scenario: loop 恢复最后一次写入期间本地关闭
- **WHEN** resume 已取得最后一个调度批次的写入所有权，文件写入挂起时 session.close 使原 epoch 失效
- **THEN** 该批次可完成发布，但旧 resume 不能设置 ready、重新装配 timer 或派发工作

#### Scenario: 异步工厂准备目录期间取消
- **WHEN** 工厂在线程等待目录操作时调用方取消，或者两个工厂同时创建同一数据卷
- **THEN** 取消准备不会登记无人拥有的运行态；同卷最多一个构造在事件循环获得所有权

### Requirement: Python timeline 版本与原子分叉

Python SHALL 在原 asyncio 状态所有权和单 JSONL 提交路径内实现根 [timeline-branches](../../../../openspec/specs/timeline-branches/spec.md) 合同。safe_points、rewind、submit、cancel 与 messages SHALL 使用关键字参数，interactive/workflow 新接纳和取消显式绑定 branch_id；workflow 续行 SHALL 使用 continuation=True 并省略 content/mode。

#### Scenario: 已确认分叉的等待者被取消
- **WHEN** rewind 的文件线程已取得追加所有权，调用方在确认前收到 CancelledError
- **THEN** 原所有者完成追加和 loop 发布或进入 faulted，锁不能提前释放；完整提交按原 operation_id 返回同一回执

#### Scenario: 重放包含伪造安全点
- **WHEN** 完整 JSONL 的 point 指向活动 turn 或 child end 后父 active 尚未清除的节点
- **THEN** 冷打开按 corrupt-session 拒绝，不公布为可分叉位置

#### Scenario: HTTP 原输入不因后续来源失权而改绑
- **WHEN** 原输入已经终结，后续 turn 使用的工具来源读取权被撤销
- **THEN** 句柄打开检查 owner 和基础 read，原输入、SSE、固定历史页与旧 ID 重试按各自固定范围继续授权；当前完整 view 仍拒绝失权正文，基础 read 或 owner 不成立也不得读取原输入

### Requirement: Python 可重建结构共享索引

Python SHALL 以不可变分块平衡序列保存原消息引用，以持久映射保存完整节点的记录版本，并由日志完整批次增量重建。冻结请求 SHALL 直接定位原版本，稀疏输入及具体调用归属不得以全历史正文扫描代替。共享末块 SHALL 为不可变 tuple；候选索引仅在完整追加后发布。该局部索引约束不等同于整次提交的成本承诺；Journal 候选与受影响校验另见下述要求。

#### Scenario: 相同截点连续空分叉
- **WHEN** 多个新分支沿同一旧安全点建立且未追加模型消息
- **THEN** 复用该截点原版本及消息 root，不复制完整消息列表，也不形成逐父分支展开的热态读取链

#### Scenario: 大摘要覆盖区间与固定尾部
- **WHEN** 已采用摘要覆盖大量 assistant/tool 原文，区间中只有少量必须保留的输入
- **THEN** 上下文读取跳过被覆盖正文，从稀疏引用保留输入；全部所需资源仍用原 prepared 参数重新授权

### Requirement: Python Journal 候选按写集验证受影响约束

Python Journal SHALL 在已完整验证的前缀上复用不可变记录 root 和插入顺序，仅复制新写集的 JSON 值。热校验 SHALL 检查写集及其受影响的旧引用、消息归属、冻结请求和 timeline 安全边界；明确可变的关联 SHALL 有可重建的内存反查，不能将每个冻结 request 的所有消息复制为依赖边。原完整校验 SHALL 保留用于逐批冷重建与独立差分验证。此要求实现根 [D-J01](../../../../openspec/changes/archive/2026-10-27-optimize-journal-candidate-validation/specs/multilanguage-sdk/spec.md)，不另行定义公开行为。

#### Scenario: 旧记录改变导致旧读取者失效
- **WHEN** 写集改写 conversation、branch、摘要来源或原接受正文，从而使未重写的旧 request/call/receipt 不合法
- **THEN** 热路径重查相关旧读取者，或明确回退完整校验，按原 corrupt-session 拒绝

#### Scenario: 线程追加失去回执
- **WHEN** 追加部分字节后失败，或完整行保存后返回失败，原等待者同时被多次取消并发生 close
- **THEN** 原所有者保持追加完成/故障边界，未经确认的候选和验证派生状态不发布，旧快照不变；close 等待线程及锁退出，重开由完整日志恢复

#### Scenario: 冷日志尾部掩盖中间改写
- **WHEN** 中间完整行修改了原不可变消息而最后一行恢复原值
- **THEN** 冷重建逐批完整验证并拒绝中间损坏，不能只验证最终表

### Requirement: Python 节点身份固定出生时记录版本

Python 的已提交 timeline head SHALL 始终绑定出生时的记录版本。Journal SHALL 在 full/hot 准备及每个完整冷重建批次内统一拒绝已提交 node ID 的再次写入，包括相同 JSON；该拒绝 SHALL 发生在文件追加及候选索引发布之前。正常新 node SHALL 保留原线程确认后发布规则，旧请求、摘要来源和旧快照不得跟随其后续记录漂移。

#### Scenario: 同值旧节点夹带后续记录
- **WHEN** 内部批次再次写入旧 node 的相同 JSON，同时写入后续摘要或其他记录
- **THEN** 整批返回 corrupt-session，原文件/序号/记录及 head 版本不变，不将校验拒绝当成追加不明故障

#### Scenario: 同 ID 不同内容
- **WHEN** node ID 已存在，新批次为其提供不同内容
- **THEN** 同样在准备时拒绝，不能用重建候选替换原版本

#### Scenario: 正常新节点追加失去回执
- **WHEN** 新 node 的追加只完成部分行，或完整行保存后返回失败
- **THEN** 原实例不发布候选版本；独立冷重建分别保留旧完整批次或恢复完整新批次，原 head 内容保持不变

### Requirement: Python 摘要候选基础与采用结果保持原记录

Python SHALL 在原 compaction 记录上保存候选和一次采用结果。旧记录的基础字段 SHALL 不变；除整条 JSON 同值重复外，仅允许为 replacement 缺省或 null 的 object 补入字符串 replacement，其他字段必须完全相同。采用后 SHALL 拒绝任何字段改写、删除或类型改变。full、hot 及逐批独立 cold SHALL 执行同一约束，不增加第二个摘要账本。

#### Scenario: 合法首次采用
- **WHEN** 原摘要候选与结果已保存，运行时首次同批保存 replacement request 及采用引用
- **THEN** 仅补 replacement 的变化被接纳，旧候选基础不变；采用后的整值重复不改变原来源

#### Scenario: 已采用来源被另一个有效摘要替换
- **WHEN** 内部批次将已采用 compaction 的 summary 改为另一个有效 request，或改变范围、前驱、扩展字段或字段类型
- **THEN** 准备或冷重建返回 corrupt-session，未确认候选不发布，原请求和旧快照保留原摘要

### Requirement: Python 冻结版本的来源定位局限于原 head

Python SHALL 使用记录 root 内的 turn/call 引用定位冻结 payload 的原输入、调用及附件来源，旧 Records 和固定 View 不得优先读取后来共享索引指向的新 key。明确 head SHALL 由本批候选或已发布版本解析，缺失 head 或原输入 SHALL 返回 corrupt-session，不借 current 或其他分支补齐。热准备、发布后读取、旧 snapshot 及逐批独立 cold SHALL 对同一来源关系作一致判断。

#### Scenario: 新输入复用旧 turn 身份
- **WHEN** 新批次或同批多个 input key 试图认领同一 turn，即使正文相同或位于不同分支
- **THEN** prepare 拒绝该别名；已绑定 input 的 turnId/requestId/submissionId 不变，正常 queued 首次赋 turn 与新 turn 不受影响

#### Scenario: 后来的工具调用使用相同 provider 坐标
- **WHEN** 后续 call 具有相同 turn/provider 坐标，旧 head 或旧 Records 仍用于生成摘要来源
- **THEN** 旧 root 只使用其原调用和附件，不借用后来 key；完整二元坐标不得因字符串分隔符被合并

#### Scenario: 本批首次采用与明确缺失 head
- **WHEN** payload 绑定尚未发布但属于本批的 candidate head，或绑定根本不存在的 head
- **THEN** 前者用候选 root 验证后按线程确认发布，后者按损坏拒绝，不改用当前全局记录

### Requirement: Python provider 目录与请求模型身份

Python SHALL 以 providers 注册唯一模型接入配置，角色 model SHALL 为精确 provider/model 字符串；目录 id 与可选 wireModelId 分离，不保留旧模型选择或并行接入注册入口。原 request.model、授权 access.model SHALL 保留完整 key，payload.model SHALL 使用锁定 wire。原请求身份与角色 provider 配置 SHALL 沿原 JSONL 与恢复检查保存，不从响应或当前默认目录重解析。

#### Scenario: 相同 wire 的不同目录 key
- **WHEN** 两个 provider 或目录项配置相同 wireModelId
- **THEN** Python 独立选择与授权各 key，发送对应 wire，持久请求仍保留原 selected key

#### Scenario: 目录变化与只读重开
- **WHEN** 原执行保存后，同 key 接入配置改变或目录不可用
- **THEN** 恢复不改用新配置；获准的只读句柄仍可访问原身份，旧格式不补造身份

### Requirement: Python attempt 逐字段确认与只读 usage

Python SHALL 在原 attempt 上原子合并五字段 usage 和 finalFields；整数边界、最终依赖、重报、Metric/cache 与分组 SHALL 遵守根 usage-statistics，不新增累计账本。Session.usage SHALL 固定完整已提交 session root/commitSeq，覆盖 loop 各轮及所有物理分支，按原请求的 model/purpose/owner/summaryFor 解析范围。

#### Scenario: 部分确认与非法重报
- **WHEN** input/output 已最终确认，缓存仍临时，或事件确认缺失值/冲突最终值
- **THEN** 合法部分保持各自状态；非法事件整次 invalid-usage，不覆盖此前计量或业务终态

#### Scenario: 快照、基础读取权与关闭
- **WHEN** 用量授权等待期间有新提交、撤权或 local close
- **THEN** 原读取只使用捕获版本，交付前重新检查基础 owner/read 及资格，不交付失权或已关闭结果；不展开正文/附件或触发恢复

#### Scenario: 范围与源码外消费
- **WHEN** SDK/HTTP 查询整个 session、输入或实际调查 ref
- **THEN** 返回共同字段与明确错误；父子/摘要不重复累计，默认包及 MCP consumer 均通过公开入口读取原事实

### Requirement: Python 父子 conversation 使用原持久执行边界

Python SHALL 实现根 [conversation-delegation](../../../../openspec/specs/conversation-delegation/spec.md) 合同，使用 `ContextVar` 绑定一次调查的 conversation/turn，不以 session 全局可变 current 指针区分并发子项。每个活动 child 由独立 `asyncio.Task` 推进，持久身份、出生权限和创建回执仍由原 Journal 批次保存；临时 Task/Event 不承担恢复事实。父调查和 interactive 主 turn SHALL 复用同一执行循环、系统 ToolCall、请求 attempt 和原 submission 的 usage。用户工具按 channel 上限、目标 configuration、输入选择与当前授权计算，不继承父 conversation 的当前工具集合。来源引用保留闭合调用归属、稳定快照和当前 read 授权检查；来源工具名不作为接收方工具授权条件。工具执行上下文提供 `generation`、`parentConversationId` 与 `configurationKey`，不暴露独立 role selector。

#### Scenario: 单许可 IDLE 与局部停止
- **WHEN** 父调查等待子项且模型/外部工具容量均为一，或某 child 失败/取消
- **THEN** Event 等待不占模型/外部工具许可、不产生新采样；ContextVar 将局部停止限于该 child 子树，父级和兄弟继续有效

#### Scenario: 并发接收和终态竞争
- **WHEN** sender 在目标采样或收尾时发送内部消息
- **THEN** 原 callRef 的独立 inbox 接收记录与 accepted 回执同批保存，接收记录不会被旧 conversation 快照覆盖；安全边界将消息及 consumed 状态同批提交，终态在同一存储锁内复查待收消息

#### Scenario: 冻结问答与恢复
- **WHEN** ask 针对正在等待的父项或已终结 child，之后发生 close 或授权未知
- **THEN** 问答使用独立无工具冻结请求，检查原上下文与嵌套 ask 的证据读取权和调用方出生工具上限；显式恢复沿原 request/call/inbox 继续，不重复已保存回答或闭合工具


#### Scenario: 委派计量与历史父身份
- **WHEN** 子项拥有独立 turn，发送方 ask 使用另一目标角色，或主 turn 在后续输入及 rewind 中变化
- **THEN** 输入按原 submission 或主 turn 关联真实 attempt，公共根调查包含持久监督后代；ask 采用目标 selected key 并归发送方，摘要沿 summaryFor 归属，旧父关系不由当前活动 turn 重新推断；child 内部 key 不开放 usage scope

### Requirement: Python 服务错误细节沿既有结果通路持久化

Python SHALL 在公开 `ServiceError` 上提供可选 JSON object `details`，并在 HTTP 错误响应、接纳后 SSE `result.error`、SDK `find_input()` 与冷读中按同一字段投影。缺省 `details` 时 SHALL 保持既有错误结构。接纳后的执行错误 SHALL 使用原 stop/terminal 记录；first stop 与取消优先级不得改变，写入失败不得发布候选错误细节。

工具调用错误包含 `details` 时，Python SHALL 将其保存在原 ToolCall 及 `tool_facts()` 的对应事实，并以 JSON `{error:{code,message,details}}` 回传模型；没有 details 时 SHALL 保留旧文本回执。SDK 只在有限拒绝点构造安全字段，不复制工具参数、结果、异常文本或内部路径。跨主体资源拒绝不得泄露目标存在性。

#### Scenario: 错误通过 HTTP 与冷读返回
- **WHEN** 已接纳的 workflow 输入失败并保存了 details，客户端经 SSE、历史读取或冷重开读取该输入
- **THEN** 每条路径都返回同一 code、message 与 details；没有 details 的既有错误不新增空字段

#### Scenario: 首次停止和日志写失败
- **WHEN** 一个已有取消 stop 后又发生带 details 的迟到异常，或错误 stop 的日志追加失败
- **THEN** 原 stop 保持不变；失败的候选 details 不进入内存投影或冷读日志

#### Scenario: 工具拒绝的安全回执
- **WHEN** 当前 conversation 无权执行某用户工具，或执行回调返回带 details 的 ServiceError
- **THEN** 原调用事实可读取结构化 details，模型收到 JSON 回执；回执和投影不包含工具 arguments、result 或异常原文

### Requirement: Python 可写数据卷由 OS 生命周期锁独占

Python SHALL 在打开 session Journal、创建或恢复 session、或修复 Journal 尾部前，先对规范化 `data_dir` 取得非阻塞 OS 独占锁，并持有至全部 session/Journals 与自建运行资源关闭。POSIX SHALL 使用标准文件锁，Windows SHALL 使用标准对应锁。进程内 `_volumes` 集合只作为同进程登记，不能替代 OS 锁。锁文件 SHALL 在释放后保留，不得 unlink。冲突 SHALL 返回 `volume-already-open`/409，可包含 `{constraint:"storage-owner"}`；其他文件系统错误不得伪装为卷冲突。close SHALL 在其他资源清理错误时仍尝试释放锁。

该锁只提供同一主机 OS 文件锁语义，不保证分布式或跨主机文件系统一致性。

#### Scenario: 别名路径竞争与独立卷
- **WHEN** 另一个进程以 symlink 别名打开已有 owner 的卷，或以独立目录打开另一卷
- **THEN** 别名请求非阻塞失败且不读取、修复或修改 Journal；独立卷可以同时取得 owner

#### Scenario: 关闭、启动失败与异常退出
- **WHEN** owner 正常 close、构造在取得锁后失败，或持锁进程被 SIGKILL
- **THEN** 已关闭或失败的 owner 释放锁，SIGKILL 由操作系统释放锁；锁文件仍保留，后续 owner 可显式打开并沿原恢复合同恢复

### Requirement: Python session 按 channel 绑定实现并显式 rebind

Python 工厂 SHALL 接收 `implementation_hashes` 映射，且映射 key 与已装配 channel 名称一致。初始 `init` 与旧 input/request 保持不可变；interactive rebind SHALL 在时间线中追加含 channel 配置与 hash 的 binding 快照及指针，后续 input 固定 binding ID，旧 input 缺省解析到 initial。rebind SHALL 按新绑定重新授权 main conversation 的用户工具集合，并与 binding/default configuration 指针一起更新当前会话未来可执行工具名；既有 tool call、input 和 child 出生授权保持原值。执行请求、工具事实及材料授权 SHALL 按其所属 input 的绑定解析。实现兼容性 SHALL 比较该 session channel 的 hash/kind 和原绑定依赖的 provider/tool spec 可用性，不加载回调、skills 或凭证。

`create_session()` SHALL 幂等首次创建，`open_session()` SHALL 仅打开已有对象且不隐式恢复或修尾；只有宿主显式调用 recover/resume 才能恢复工作。HTTP SHALL 暴露 configure 授权的 `POST /channels/{channel}/sessions/{sessionId}/rebind`。rebind SHALL 要求 `{expectedHead,implementationHash}`、当前 hash 与分支头匹配，并在提交边界确认无活动输入/调用、待提交文件操作、回调、子任务及排队工作。首版只支持 interactive 初始或 turn 收尾边界，其他 kind 返回 `unsupported-capability`；rebind 不创建输入、不恢复、不重放、不改旧事实。配置与输入在授权等待后 SHALL 复核 binding ID；rewind 通过其时间线截点继承原 binding/defaults。

#### Scenario: 打开不自动恢复，显式接受新 channel 实现
- **WHEN** 已有 interactive session 的 channel hash 改变，宿主重新打开、查看并以原 branch head 显式 rebind
- **THEN** open/view 不派发工作；兼容性先返回 false，rebind 追加新 binding 后返回 true，旧 input/request 和历史保持原值

#### Scenario: 绑定切换并发与恢复
- **WHEN** rebind 与输入/配置授权竞争，或 rebind 时存在执行中、排队或未完成 I/O；随后服务再次冷打开
- **THEN** 在途工作返回 `session-busy`；授权后提交者重读 binding 并重新校验；冷打开不隐式恢复，宿主显式 recover 后按已持久 binding 继续

#### Scenario: channel 缺失和不支持的状态迁移
- **WHEN** 旧 session 的 channel 当前未装配，或目标 channel kind 不支持迁移
- **THEN** 历史仍可按当前 read 授权查看、availableHash 为 null 或兼容性为 false；rebind 返回 `implementation-unavailable` 或 `unsupported-capability`，不改旧快照

### Requirement: Python session 活动从 Journal 派生

Python SHALL 以 `Session.activity(conversation_id=None)`、session scope 的 `Session.watch(conversation_id=None)` 和现有 input scope `Session.watch(request_id=...)` 实现根 [session-service](../../../../openspec/specs/session-service/spec.md) 合同。两个观察 scope SHALL 互斥。HTTP SHALL 提供 session `/activity` 与 `/events`；SSE snapshot/activity 事件携带 `{sessionId,commitSeq,conversations,requests}`，工具事件只携带原身份、状态、已保存时间及 `SHA-256(rawArguments UTF-8)`，不交付参数/结果正文。loop activity SHALL 只投影当前活动轮；等待下一轮时保留最近完成轮，尚无轮次时返回空列表。模型 request 状态 SHALL 为 `pending/running/completed/failed/cancelled/unknown`，压缩替换 request 按实际 ref 的 owner/attempt 投影。用户工具 SHALL 在首次 dispatch intent 与 attempt 同批写入 `startedAt`，后续 attempt 保留首值，旧记录不得倒填；工具终止时用 `terminalAt` 投影 `endedAt`。`evidence.isError=true` SHALL 投影为 `failed`。所有数据 SHALL 从同一已提交 Journal/timeline view 派生；无观察者时提交路径不得扫描投影，活动观察者的每次交付仍检查当前 read 权。无原始时间 SHALL 返回 null，不能读取时钟合成时间。

#### Scenario: 当前活动及预览按观察范围投影
- **WHEN** 客户端读取 session/activity 或订阅 session/conversation scope 的 events，且存在未完成的 reasoning 预览
- **THEN** activity 与 SSE 只附加当前 scope 的 partials；每项仅含 requestRef、attempt、conversationId、turnId、blocks，空集合省略；撤权后不得交付捕获的快照

Python SHALL 支持 interactive `tool_facts/read_tool_value` 的 `{requestId,conversationId}` scope 与 workflow/loop 的 `{requestId,investigationRef}` scope，二者互斥；interactive ToolFact SHALL 含真实 `conversationId` 而省略 `investigationRef`，workflow/loop 保留 `investigationRef` 并补真实 `conversationId`。分页游标 SHALL 固定原 input、turn、绑定、scope 和 commit 边界；值读取按 input 原绑定的工具来源逐次检查当前 read 权。`Session.find_input(request_id).progress` SHALL 保留最后已提交 progress，包括终态输入。

#### Scenario: 活动观察冷重开与撤权
- **WHEN** session 从已提交 Journal 冷打开，或观察期间当前读取权被撤销
- **THEN** 冷读重建相同快照，可能已执行但没有结果的工具显示 `unknown`，零派发工具显示 `not-executed`；失权关闭观察或拒绝读取，不恢复执行

### Requirement: 推理文本按类型流出并随响应保存

Python SHALL 实现根 [session-service](../../../../openspec/specs/session-service/spec.md) 合同。默认 Chat Completions 适配器 SHALL 将 `delta.content` 与 `delta.reasoning_content` 转成有序 `text` / `reasoning` blocks；同帧正文先于推理，相邻同类 block 合并。消息 `content` 与响应 `text` SHALL 只含正文；其他 provider 字段（包括 summary、signature、encrypted）不得猜测为文本。文本型自定义 protocol 的 `text` SHALL 成为 text block。持久 assistant history 与已接纳 request result SHALL 保存 blocks，后续 assistant 消息 SHALL 将 reasoning block 拼入 wire `reasoning_content`。

尚未接纳的内容 SHALL 仅作为按 requestRef/attempt 隔离的易失预览流出，不创建 token 日志记录。输入和 session/conversation SSE SHALL 提供类型化 delta；snapshot/activity 可包含对应范围的当前 `partials`。正文与推理共同受每响应 1 MiB 限制。重试、失败、取消、停止及关闭 SHALL 清空相关预览。只有 Journal 中已接纳的完整 request result 可由 `Session.response(request_ref)` 或 HTTP `/responses/:requestRef` 读取；资源 SHALL 返回 sessionId、requestRef、commitSeq、原模型、正文、stop 和 blocks，未接纳时返回 `response-not-found`。响应读取 SHALL 依据原 input/binding/source history 并重检当前 read 权限，不触发 provider、恢复或工具执行；rewind 后 SHALL 仍按原 request 关系读取历史结果。

#### Scenario: 混合正文和推理流

- **WHEN** provider 分片交错发送正文与 reasoning_content，或单帧同时包含二者
- **THEN** 客户端按分片顺序收到 typed delta，最终 assistant 历史保留 blocks，正文投影不包含推理，后续请求回送 reasoning_content

#### Scenario: 仅正文的自定义协议

- **WHEN** 自定义 protocol 仅返回普通文本
- **THEN** 接纳的 response 与 assistant history 仅有 text blocks，不合成推理

#### Scenario: 预览终止与历史读取

- **WHEN** 一次 attempt 失败、请求被取消或 session 关闭，或调用方读取已接纳/历史 requestRef
- **THEN** 预览被丢弃；只有已接纳完整结果可读取，且读取按原 input/binding/source 检查当前 read 权限，不执行模型请求

### Requirement: Python 预算查询投影原冻结 request

Python SHALL 暴露 `Session.context(request_ref)` 与 HTTP `/context?requestRef=...`。查询按 requestRef 定位已冻结请求，使用该 request 所属 input 的原 binding、configurationKey、selected model 与持久的 `estimatedInputTokens`；输出预留来自该 request 冻结 payload，headroom 来自其原 configuration 与 input limits。不得重序列化或重估旧 payload，不得使用当前模型目录、当前 binding 或累计 provider usage 替代原事实。DTO SHALL 严格包含 `{sessionId,requestRef,commitSeq,model,contextTokens,estimatedInputTokens,reservedOutputTokens,headroomTokens,remainingInputTokens}`；剩余值为四项已知时的 `max(0, contextTokens-estimatedInputTokens-reservedOutputTokens-headroomTokens)`，任一项未知时为 null。未完成但已冻结的 request 可读取；queued 且尚无 requestRef 的 input 不生成预算。查询 SHALL 使用原 request/input/source 的当前 read 授权，不调用模型、工具、skills、MCP 或 compaction，不写 Journal。

#### Scenario: 活动、历史与替代 request 各读原预算
- **WHEN** 查询一个运行中的已冻结 request、rebind 前的旧 input、rewind 后的历史 request，或 compaction 的 summary/replacement request
- **THEN** 各 ref 返回其原 model、冻结输出预留、input 估值及绑定 headroom，不依赖是否已有 result，也不混用不同 request 的估值

#### Scenario: 未知 ref、非法 scope 与撤权
- **WHEN** requestRef 不存在、HTTP query 缺失/重复/空值，或读取期间当前 read 权被拒绝
- **THEN** 分别返回 `request-not-found`/404、`invalid-context-scope`/400 或权限错误，不泄露受限 request 的预算

### Requirement: Python session metadata 与静止删除沿生命周期边界

Python SHALL 允许 `create_session(..., metadata=...)` 接收 JSON object，并在首次 `init` 同批记录中原子保存；省略时视图省略 `metadata`，获准的 `Session.view()` 与 `AgentServer.list_sessions()` SHALL 返回深拷贝。相同 channel/sessionId 的重试不覆盖首次 metadata。`AgentServer.delete_session()` SHALL 先检查主体归属与当前 `delete` 授权，不依赖历史输入读取权或当前实现兼容性；只允许没有非终态 input、排队输入、在途 job/callback/子项、待提交 I/O 或等待中 loop 调度的 session。拒绝 SHALL 返回 `session-busy`/409 且不改变工作。

`_storage_gate` SHALL 只协调目录扫描、加载/删除任务登记及目录 rename/对象注销，不在 gate 内等待 key 生命周期锁或单 Journal 的加载、修尾和初始化写盘。load/delete Task SHALL 自己持有对应 key 的生命周期锁及清理登记，取消等待者不转移其 I/O 所有权。recover SHALL 在 gate 内固定已初始化原对象及冷加载任务，在 gate 外等待加载并按装载时的初始化状态确定原对象快照，随后执行授权和恢复；后来的首次 create 不得使原空目录进入此前 recover 的执行范围。创建授权在锁外，首次 init 在 key/storage 锁内复核原对象身份及关闭状态。获准删除时，旧 `_Stored` 先阻止迟到读取/提交，再在 gate 协调下将目录原子移出 `sessions/` 并注销原对象，最后在 gate 外清理临时目录。旧句柄、旧授权与旧 recover 不得接管同 ID 新对象。close SHALL 先阻止新结构操作，在 gate 外等待已登记 load/delete 任务及 session 的初始化、追加和其他受控 I/O，再释放卷；不得持 gate 等待仍需取得 gate 的删除任务。扫描、rename 仍是结构性串行边界；本约束不承诺消除慢文件系统的全部等待。

#### Scenario: 同 ID 重试与授权视图
- **WHEN** 首次创建保存 metadata M1，重试提供 M2，或两个 session 使用相同业务 ID
- **THEN** 重试返回 M1，业务 ID 不自动去重；获准 view/list 返回已保存副本，未授权主体无法读取 metadata

#### Scenario: 忙碌、停止和 loop 调度
- **WHEN** session 有在途/排队/冷恢复输入、未收尾 child，或 loop 正等待下一轮；或 loop 已停止且所有工作收尾
- **THEN** 前述忙碌 session 返回 `session-busy` 且不停止工作；静止 session 可删除，包含尚未启动和已停止 loop

#### Scenario: 旧授权跨删除与同 ID 重建
- **WHEN** 删除授权或输入授权挂起，期间旧 session 被删除并以相同 ID 显式重建
- **THEN** 旧删除不得删除新对象，旧输入不得写入新 Journal；旧句柄报告 `session-closed`

#### Scenario: recover 固定对象快照
- **WHEN** recover 已固定 A/B 对象并停在 A 的 execute 授权；旧 B 被删除，同 ID 新 B 接纳输入、开始模型调用后 close；随后放行 A
- **THEN** 旧 recover 不得再次派发新 B 或改动其 Journal；宿主显式对新 B 调用 resume 后，原输入可以完成

#### Scenario: 移出后清理失败与 close 竞争
- **WHEN** 目录 rename 成功后清理失败，或 server 在受控删除 I/O 期间关闭
- **THEN** list/open/recover 不复活旧 session；close 等待删除 I/O 后才释放卷锁

### Requirement: Python 同树 conversation 等待从原 ToolCall 派生无环依赖

Python SHALL 按根 [conversation-delegation](../../../../openspec/specs/conversation-delegation/spec.md) 的原生语义扩展 `conversation_observe`。显式目标 SHALL 属于当前 session、input 和有效归属树；省略目标仍选直属 child，取消仍只控制直属 child。caller 自身只可作为 `wait=true` 环候选，`wait=false` 自观测保持 `conversation-forbidden`。目标摘要不包含历史或正文。创建回执 SHALL 返回 `{wait:{conversationIds:[conversationId],wait:true}}`，observe 描述 SHALL 对所有具备该工具的 conversation 指引使用原 ID 等待，不创建 sleep/task 占位或快照轮询。

Python SHALL 在 `_Stored.storage` 和 active commit 串行边界内从原 conversation/turn 及持久 ToolCall 推导依赖图：未终结 child 使活动 parent 指向 child；活动 `turn.batch` 中首次派发、无 evidence/outcome、全部目标未终结且 caller 无 pending message 的 `conversation_observe(wait=true)` call 指向其目标。目标沿图到达 caller（含 caller 自身）时 SHALL 返回 `wait-deadlock`，details 为 `{constraint:"wait-cycle",conversationId,targetConversationId}`；不得停止目标。仅实际进入等待时 SHALL 在原 call 上提交第一次 `attempts=1` 和 `startedAt`，不建新等待/边记录；恢复 SHALL 重用首次派发事实并重新派生/检查环。消息、终态、失败或取消 SHALL 解除原等待边。wait-any、消息优先、原 deadline、当前工具授权、显式 resume 与模型/工具许可语义保持原值；等待 SHALL 释放 Journal lock 与模型/工具许可。

#### Scenario: 并发互等与隐式 join
- **WHEN** 同树兄弟并发互等、形成多级等待环、caller 等待自身或祖先，或某个 wait 已有 message/终态
- **THEN** 串行接纳至多一侧，形成环的候选作为普通工具失败返回 `wait-deadlock` 和 cycle 详情；已有 message/终态按原即时回执返回，不保留陈旧等待边

#### Scenario: 首次阻塞、唤醒与显式恢复
- **WHEN** wait 在单模型/单工具许可下真正挂起，收到内部消息/目标终态后发现当前权限已撤销，或服务关闭后由宿主显式 resume
- **THEN** 原 call 仅首次挂起记录一次 attempts/startedAt；唤醒后按持久状态重查并复核当前权限；恢复不重复 attempt、不创建新模型请求/等待任务，目标可继续取得许可
