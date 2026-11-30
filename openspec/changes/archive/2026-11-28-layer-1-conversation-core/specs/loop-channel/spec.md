## REMOVED Requirements

### Requirement: 固定间隔执行有限流程
**Reason**: 定时调度与周期循环属于宿主业务编排职责，硬编码 `loop` 通道已从 SDK 核心移除。
**Migration**: 宿主使用外部调度器（定时器、作业队列或 cron）按业务节拍打开 `Session` 并向持久或临时 `Conversation` 投递新一轮输入。

### Requirement: 首次启动和可信定时输入
**Reason**: SDK 不再内置首次定时唤醒状态机，也不校验业务 `submitter` 身份。
**Migration**: 宿主调度器自行管理首次触发时机并携带幂等 `operationId` 向目标 `Conversation` 提交输入。

### Requirement: 固定节拍和不重叠
**Reason**: 防重叠串行排班（或排队积压）策略因业务而异，交由宿主调度器搭配 `Conversation` 当前生命周期状态（`'idle'` vs `'active'`）控制。
**Migration**: 宿主在触发前检查目标对话状态，或使用 Layer 2 的 `followUp` 排队语义避免并发冲突。

### Requirement: 持久提交和轮次隔离
**Reason**: 轮次持久提交与按轮归零预算已作为所有 `Conversation` 的基础保证提供。
**Migration**: 根据是否需要跨周期保留记忆，为目标对话选择 `retention: 'persistent'` 或每次创建 `retention: 'ephemeral'` 子对话。

### Requirement: 单轮失败和持续调度
**Reason**: 单轮异常不损毁持久 `Conversation` 的保证已内聚至通用轮次收口机制，后续是否继续触发由宿主调度器决定。
**Migration**: 宿主捕获单轮结构化失败结果后按自身退避或告警策略安排下一次触发。

### Requirement: 当前授权和锁定版本
**Reason**: SDK 已剥离业务主体实时重授权，模型与工具版本锁定则统一由 `Conversation` 轮次接纳边界负责。
**Migration**: 宿主在触发周期任务前自行校验业务租户状态，依赖 `Conversation` 接纳快照保证单轮内配置稳定。

### Requirement: 每轮可查询的进度
**Reason**: 专属 `loop` 轮次视图已统一合并至通用 `Conversation` 历史与活动快照查询。
**Migration**: 通过统一的 `Session` 活动快照与 `Conversation` 消息/工具事实查询接口跟踪每轮执行进度。
