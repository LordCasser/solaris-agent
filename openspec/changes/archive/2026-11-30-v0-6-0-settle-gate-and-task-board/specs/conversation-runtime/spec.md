## MODIFIED Requirements

### Requirement: 声明式 Profile 与三模式 CompletionPolicy 完成门控
SDK SHALL 通过声明式 `Profile` 定义 `Conversation` 的系统指令、模型选择、允许工具集、上下文策略、委派边界、可选任务黑板与 `CompletionPolicy`，并支持三类显式完成模式：
- `mode: 'open'`：模型停止发起工具调用并产出合法助手回复后进入 `CompletionGate`，SHALL NOT 挂载 `submit_turn_output` 工具；
- `mode: 'strict'`：运行时 SHALL 自动挂载内置工具 `submit_turn_output`（若声明 `outputSchema` 则以其作为参数 Schema），模型 MUST 成功调用 `submit_turn_output` 并通过 Schema 校验与可选宿主 `validate(candidate, ctx)`（`ctx` 包含只读 `conversationMetadata`）门控后方可进入后续结算；
- `mode: 'collaborative'`：运行时挂载 `submit_turn_output` 供结构化结论交付，同时允许模型在无挂起任务时以普通助手消息进入 `CompletionGate` 结算回到 `'idle'` 等待后续协作信号。

在 `mode: 'strict'` 下：
1. 若模型未调用 `submit_turn_output` 即结束工具调用，运行时 SHALL 在剩余单轮预算内注入完成义务提示并继续采样；
2. 若 `submit_turn_output` 参数未通过 `outputSchema` 校验或宿主 `validate` 返回 `{ accepted: false, feedback }`，运行时 SHALL 将该调用配对为 `isError: true` 且包含具体错误反馈的标准 `role: 'tool'` 回执，SHALL NOT 回删已采样的 `assistant` 消息，以保持前序 Prefix KV Cache 完整命中。

此外，三种完成模式均 SHALL 支持可选的轮次结算裁决策略（`onBeforeSettle`、命名策略表 `settlePresets` 及单轮打回上限 `maxSettleBounces`，缺省 `5`），允许宿主在 `CompletionGate` 对拟结束的轮次执行确定性规则或零污染 `probe()` 评估并返回 `settle`、`continue(feedback)` 或 `pause(reason)`，无需在 SDK 内硬编码单一的业务 `Goal` 流程。

#### Scenario: strict 模式候选被宿主校验器驳回后原地纠偏通过
- **WHEN** `Profile` 声明 `completionPolicy: { mode: 'strict', outputSchema, validate }`，首次 `submit_turn_output` 触发 `validate` 返回 `{ accepted: false, feedback: '缺少风险等级字段依据' }`
- **THEN** 运行时保留原 `assistant` 调用并追加带该反馈的 `isError: true` 工具回执触发重采；模型第二次提交合规结构并通过 `validate` 后轮次成功完成并持久化结构化结果

#### Scenario: 无工具单次推理通过 Profile 直接表达
- **WHEN** 宿主以 `tools: []` 与 `completionPolicy: { mode: 'open' }`（或带 `outputSchema` 的 `'strict'`）运行单轮对话
- **THEN** 对话按声明完成无业务工具推理或结构化输出校验，无需单独通道类型

#### Scenario: open 模式配置 onBeforeSettle 自定义 Goal 门控在同一轮内闭环验收
- **WHEN** `Profile` 声明 `mode: 'open'` 并配置 `onBeforeSettle`，模型首次停止工具调用输出阶段小结时 `onBeforeSettle` 返回 `{ action: 'continue', feedback: '请补跑回归测试确认无回归' }`，模型补跑测试后第二次输出结论时返回 `{ action: 'settle' }`
- **THEN** 对话在第一次候选时保持 `'active'` 不假进 `'idle'`，通过成对 `synthetic: true` 回执无缝继续同轮采样，第二次通过门控后才原子进入 `'idle'` 并发出唯一一次 `turn_completed`

### Requirement: 对话级自定义隔离元数据（Conversation Metadata）与工具上下文只读透传
宿主侧编程接口 `CreateSessionOptions`（根对话）与 `CreateConversationOptions`（派生对话）SHALL 支持可选结构化 JSON 对象 `metadata`（上限 `16 KiB`；非对象或超限输入以 `400 invalid-input` 拒绝；该字段严格属宿主权威控制面，严禁向模型工具入参开放写入）：
- 该 `metadata` MUST 原样持久化于对应 `conv:<conversationId>` 记录并在对话视图中可读；当模型通过 `conversation_spawn` 派生子对话时，若宿主在 `AgentServerOptions` 配置了可选钩子 `resolveSpawnMetadata`，运行时 SHALL 调用该宿主钩子为子对话生成专属隔离 `metadata`（如独立工作树或沙盒标识），未配置钩子时默认只读继承父对话绑定的宿主 `metadata`；
- 每次在该对话上调度执行领域工具、评估动态工具审批策略（`ApprovalEvaluationContext`）、执行结构化交付校验（`TurnValidationContext`）或执行轮次结算门控（`TurnSettleContext`）时，运行时 MUST 在对应上下文对象上只读暴露该对话绑定的 `conversationMetadata`，使宿主回调可据此隔离工作目录、沙盒或租户上下文而无需在 SDK 内置领域概念。

#### Scenario: 为子对话绑定工作树隔离元数据并在领域工具上下文读取
- **WHEN** 宿主以 `metadata: { worktree: '/tmp/wt-1', branch: 'feat/x' }` 创建子对话 `C1` 并在 `C1` 内触发领域工具执行
- **THEN** `C1` 的持久化对话记录包含该 `metadata`，且领域工具收到的 `ToolContext.conversationMetadata` 精确等于 `{ worktree: '/tmp/wt-1', branch: 'feat/x' }`

#### Scenario: 为子对话绑定工作树隔离元数据并在工具及审批与完成门控上下文一致读取
- **WHEN** 宿主配置 `resolveSpawnMetadata` 为每个派生子对话分配独立 `{ worktree: '/tmp/wt-child-1' }`，子对话触发动态 `approvalPolicy`、领域工具执行及 `CompletionPolicy.validate`
- **THEN** 子对话持久化记录保存 `{ worktree: '/tmp/wt-child-1' }`，且 `ApprovalEvaluationContext`、`ToolContext` 与 `TurnValidationContext` 中读取到的 `conversationMetadata` 均精确等于该对象
