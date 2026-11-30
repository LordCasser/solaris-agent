## REMOVED Requirements

### Requirement: 程序控制的单次流程
**Reason**: 硬编码的 `workflow` 宿主步进通道与专属 `WorkflowRecord` 状态树已退役，多阶段编排统一建立在 `Session` + `ConversationRegistry` 之上。
**Migration**: 宿主程序直接通过 `Session` 创建与驱动一个或多个具名 `Profile` 的 `Conversation`（按需选用 `persistent` 或 `ephemeral`）。

### Requirement: 稳定调用与检查点
**Reason**: 专属 `saveCheckpoint` / `WorkflowRecord` 检查点机制已由正交的 `SessionJournal` 持久对话历史与宿主自身业务状态存储取代。
**Migration**: 利用 `Conversation` 持久轮次边界与幂等指令 ID（`operationId`）衔接宿主工作流状态。

### Requirement: 同一 advance 显式组合不同调查
**Reason**: 原 `workflow.advance` 内部嵌套的 `investigations` 现已统一提升为一等公民子 `Conversation`。
**Migration**: 父 `Conversation` 或宿主并发创建多个绑定不同 `Profile` 的 `ephemeral` 子 `Conversation` 并收集其结构化输出。

### Requirement: 直接请求同 key 在途唯一
**Reason**: 原 `workflow` 直接无工具 `request(key)` 已由统一的 `Conversation` 轮次或非侵入 `conversation.sideband` 取代。
**Migration**: 使用独立 `ephemeral` 对话或 `conversation.sideband` 发起辅助推理，并通过调用方幂等键去重。

### Requirement: workflow 期限声明
**Reason**: 专属 `workflow` 期限已统一收敛至 `Profile` 三维解耦配额中的 `turnDurationMs` 与步骤看门狗。
**Migration**: 在目标 `Profile` 的配额配置中声明 `turnDurationMs` 与 `toolExecutionTimeoutMs`。

### Requirement: 进度来自已提交事实
**Reason**: 基于 `SessionJournal` 已提交事实投影进度的原则已上收为 `Session` 与 `ConversationRegistry` 全局通用合同。
**Migration**: 通过 `Session` 活动快照与 `Conversation` 已提交历史读取执行进度。

### Requirement: 取消与完成竞争
**Reason**: 取消与完成在单一串行提交边界裁决的规则已统一进入 `Conversation` 轮次收敛与 `Directive` 事务模型。
**Migration**: 对目标 `conversationId` 调用标准取消指令并依据原子提交后的终态判别结果。

### Requirement: 父流程读取所属调查的已提交工具事实
**Reason**: 调查已统一为标准子 `Conversation`，工具事实查询天然支持按任意 `conversationId` 检索。
**Migration**: 直接按子对话 `conversationId` 调用 `Session` 工具事实查询接口。

### Requirement: 调查事实和证据读取有界且重新授权
**Reason**: 有界分页读取已保留在通用产物机制（`read_artifact` 与有界事实查询）中，而 SDK 侧业务主体重授权已按职责边界剥离。
**Migration**: 使用通用工具事实与产物分页接口读取，业务访问控制由宿主层裁决。

### Requirement: Workflow 调查必须提供本机 end 工具
**Reason**: 专属 `end` 工具已升级并泛化为所有 `Profile` 可选配的内置 `submit_turn_output` 工具（`completionPolicy.mode: 'strict'`）。
**Migration**: 将子对话 `Profile` 配置为 `completionPolicy: { mode: 'strict', outputSchema, validate }`，无需手工注册本机 `end` 工具。

### Requirement: 自动声明并冻结完成义务
**Reason**: 完成义务的自动挂载与冻结已统一由 `Profile.completionPolicy` 在轮次接纳边界负责。
**Migration**: 在 `Profile` 上声明 `completionPolicy.mode: 'strict'`，系统自动同源装配 `submit_turn_output` Schema 与 Layer 4a 指引。

### Requirement: end 成功提交候选才结束调查
**Reason**: 该语义已完整内聚至 `CompletionPolicy` 的 `strict` 模式门控（含宿主 `validate` 回调）。
**Migration**: 使用 `completionPolicy: { mode: 'strict', outputSchema, validate }` 保障结构化候选验收后才收敛轮次。

### Requirement: end 独占批次并保留全部配对
**Reason**: 工具回执严格成对闭合及结构化提交门控已统一由 `Conversation` 批次配对器与 `CompletionGate` 承担。
**Migration**: 依赖 `submit_turn_output` 与 `CompletionGate` 在全部在途工具收敛后再确认轮次完成。

### Requirement: end 恢复沿用原证据且服从停止优先级
**Reason**: 崩溃恢复沿用已落盘证据及取消优先裁决已合并至通用 `Conversation` 恢复状态机。
**Migration**: 使用 `session.recover()` 对包含 `submit_turn_output` 调用的未收口对话执行确定性恢复。

### Requirement: 遗漏 end 的纠正沿原预算与执行边界推进
**Reason**: 未履行结构化提交义务时的同轮引导重采及单轮预算扣减已统一由 `CompletionPolicy` 的 `strict` 门控执行。
**Migration**: 配置 `completionPolicy.mode: 'strict'` 与 `maxTurnSteps`，遗漏 `submit_turn_output` 时在单轮剩余步数内自动引导纠偏。

### Requirement: 纠正提交可恢复且不覆盖停止
**Reason**: 纠偏重采消息作为标准历史记录持久化并服从停止指令的规则已内聚至通用 `ReActLoop`。
**Migration**: 直接依赖通用 `Conversation` 轮次状态机与取消指令语义。
