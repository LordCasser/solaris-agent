## REMOVED Requirements

### Requirement: 连续对话与有界队列
**Reason**: 连续多轮对话不再作为专属 `interactive` 通道存在，已上收为 `retention: 'persistent'` 的通用 `Conversation` 与 `Directive` 队列能力。
**Migration**: 创建 `retention: 'persistent'` 的 `Conversation` 并通过统一输入/指令接口（`followUp` 有界排队）驱动多轮对话。

### Requirement: 停止与未纳入输入
**Reason**: 取消时回收未消费排队输入（`reclaimQueuedInputs`）已泛化为任意 `Conversation` 可用的正交 `Directive` 行为。
**Migration**: 在取消或打断指令中显式指定排队输入回收行为（详见 Layer 2 `async-execution-engine`）。

### Requirement: steer 在主 step 边界纳入
**Reason**: 步边界吸收 `steer` 输入已泛化为通用 `ReActLoop` 在 `BoundaryCommit` 相位的核心能力，适用于任意 `Conversation`（含子对话）。
**Migration**: 对任意活跃 `conversationId` 发送 `steer` 指令，在 `BoundaryCommit` 安全点无损并入上下文（详见 Layer 2 `async-execution-engine`）。

### Requirement: 实际能力声明
**Reason**: 通道级固定能力标签已由声明式 `Profile`（工具集、`CompletionPolicy`、`toolScheduling`、委派与人工交互开关）取代。
**Migration**: 直接读取目标 `Conversation` 当前绑定的 `Profile` 配置快照获取精确能力声明。

### Requirement: 临时正文不冒充持久结果
**Reason**: 流式草稿分片与 `SessionJournal` 已提交持久消息严格区分的规则已上收为全 `Session` 通用活动流合同。
**Migration**: 通过 `Session` 统一活动流区分实时流式增量事件与已落盘的完成消息。

### Requirement: 主轮以最终助手回复完成
**Reason**: 轮次收敛条件现由 `Profile.completionPolicy`（`open | strict | collaborative`）统一声明，不再局限于自然文本回复一种形态。
**Migration**: 按业务需要配置 `completionPolicy.mode: 'open'`（自然回复完成）或 `'strict'` / `'collaborative'`。

### Requirement: 重连与跨输入补历史
**Reason**: 断线重连后基于持久日志序号补齐历史与续订活动流已是通用 `Session` 查询与观察能力，且不再隶属任何 HTTP/专属通道。
**Migration**: 使用统一的 `Conversation` 历史分页查询与 `Session` 事件流订阅衔接断线重连。

### Requirement: 正文连接隔离
**Reason**: 多个观察者订阅同一 `Session` 时的慢消费者有界缓冲隔离已统一由 `Session` 事件总线承担。
**Migration**: 直接订阅 `Session` 范围观察流，各订阅句柄独立维护游标与有界缓冲。

### Requirement: Reasoning attempt 流与已接受历史
**Reason**: 推理流分片（`reasoning`）与最终被采纳历史的分离存储与展示适用于所有 `Conversation`。
**Migration**: 通过通用活动流监听实时 `reasoning` 增量，通过 `Conversation` 历史接口读取已采纳消息。

### Requirement: 空闲边界显式手动压缩
**Reason**: 上下文压缩已升级为基于 `conversation.sideband` 与 `ContextUnit` 的通用 `ContextManager` 能力，覆盖全部长程对话。
**Migration**: 调用通用 `conversation.compact()`（或自动双水位触发），详见 Layer 4 `context-compaction`。

### Requirement: 手动压缩的授权与显式恢复
**Reason**: SDK 侧业务主体授权已剥离，而压缩候选的崩溃安全采用与单飞去重已内聚至通用 `ContextManager`。
**Migration**: 直接对目标 `Conversation` 触发压缩并在崩溃重启后依赖 `SessionJournal` 原子快照恢复。

### Requirement: 精确主轮的打断接纳
**Reason**: 同轮打断（`interrupt`）不再局限于根主轮，已泛化为面向任意 `conversationId` 的正交 `Directive` 控制原语。
**Migration**: 向目标 `conversationId` 提交 `interrupt` 指令并配合幂等操作标识（详见 Layer 2 `async-execution-engine`）。

### Requirement: 失效决定与有限排空
**Reason**: 打断时放弃未落盘流式草稿（`discardUncommittedDraft`）与有界排空在途工具的规则已统一进入 `Directive` 三阶段事务引擎。
**Migration**: 使用 `Directive` 的 `BehaviorSet` 控制草稿丢弃与在途工具终止行为（详见 Layer 2 `async-execution-engine`）。

### Requirement: 同轮认领与下一请求冻结
**Reason**: 打断或引导输入在 `BoundaryCommit` 原子认领并冻结下一轮模型请求的机制已统一为 11 相位 `ReActLoop` 的标准流转。
**Migration**: 依赖通用 `ReActLoop` 的 `BoundaryCommit -> Sampling` 相位推进（详见 Layer 2 `async-execution-engine`）。
