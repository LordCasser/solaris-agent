## Context

Grow 的工具通过原任务 ID 注册异步 waiter，完成路径交付已保存结果并唤醒；其指引与派发回执明确原 ID、正等待和部分依赖，避免额外 sleep task。多目标 wait-all、有限等待与完成后主动通知属于 Grow 本身的合同。Solaris 已有 wait-any、原 turn 期限、持久 ToolCall、Journal 提交通知和显式 resume，沿用自身合同。

研究入口：[Grow 调研记录](codex://threads/01a18739-c871-7481-b252-809e58d9074b)、[waiter 注册](../../../../../grow/crates/codegen/tools/src/implementations/grow_build/task/coordinator/query.rs)、[完成交付](../../../../../grow/crates/codegen/tools/src/implementations/grow_build/task/coordinator.rs)、[指引验收](../../../../../grow/openspec/changes/archive/2026-10-29-clarify-delegated-result-wait-guidance/verification.md)。本轮不修改 Grow。

## Decisions

### 复用观测入口

`conversation_observe({conversationIds:[id],wait:true})` 就是显式等待入口，不另加 conversation_wait。显式目标沿 ask/send 的同一 session/input/有效根归属检查；snapshot 也可读同树状态摘要，cancel 仍只控制原 turn 的直接 child。省略 conversationIds 的默认值与 100 项上限不变。

返回仍为 `{items,reason}`；items 不新增正文，reason 为 snapshot/message/completed，completed 代表有目标已终结，成功、失败和取消须看各 item.status。多 ID 仍为 wait-any。收到消息先返回 message，即使目标同时终结；不把消息或等待退出冒充完成。没有新超时选项，原 turn deadline 到达走原取消路径。

### 原 ToolCall 中的等待接纳

仅在确实需要挂起时接纳等待。在同一 session 串行提交边界重新取得 caller、目标、当前 turn、停止与消息/终态事实，检查依赖后在原 ToolCall 保存首次 dispatch（attempts=1、startedAt）。恢复原调用不增加 attempt，不建立新的 wait ID、数据库或持久边集合。派发后未有 evidence/outcome 且仍属于活动 batch 的 observe(wait=true) 可派生为活动等待；已可返回消息/终态的调用不再贡献等待边。

等待只观察现有工作，不转移目标的 owner 或创建执行；原父调度器和显式恢复负责启动已接纳 child。等待期间不持有 Journal 锁、模型许可或外部工具许可。

### 环检测

图节点为同一有效根内的具体 conversation turn，不用可复用 configurationKey 作身份。边包括：

1. 每个活动 parent 到尚未终结的直接 child：parent 的成功完成必须等待其 child 收尾，即使 parent 尚未显式等待。
2. 已接纳、尚未结束的显式等待：caller 到其尚未终结目标。

候选等待的全部目标都未终结且没有 caller 待收消息时，才检查候选边。若任何目标可沿现有边到达 caller，返回 `wait-deadlock`，details 为 `{constraint:"wait-cycle",conversationId,targetConversationId}`。显式等待自身也返回该错误。检查和首次 dispatch 同一串行边界完成，同时 A/B 互等只能先接纳一方，另一方收到普通工具失败回执，conversation 可继续处理。

多目标是 wait-any，但依赖图要求无环；即使集合中另有独立目标，也拒绝形成环的候选边，不引入 AND/OR 死锁求解。已终结目标、待收消息、失败或已取消调用不留下阻塞边。派生图在接纳/恢复时读取原记录，不靠进程内 futures 或新边账本；恢复同样检查原等待，原来源、父子归属和期限均不重置。

### 唤醒与模型指引

注册通知后再检查条件，完成/失败/取消的提交触发通知；唤醒后重新读取已提交事实，不能以通知 payload 冒充状态或结果。任意无关提交不结束等待。原回执写失败继续沿同一 ToolCall 恢复，不能重新创建子项或补发已完成模型请求。关闭移除本地 waiter，保留接纳位置；完成后不自动创建 synthetic turn。

创建回执新增 `wait:{conversationIds:[原conversationId],wait:true}`，明确交给 conversation_observe；恢复生成回执复用同一格式。固定指引在 observe 可用时提供，不依赖 create 是否因最大代数隐藏。说明只等待当前下一步所需依赖；独立工作结束后使用原 ID 的 wait，不创建 sleep/task 占位、不重复快照轮询或轮询模型。

## Native designs and validation

实现细节分别维护于 [TypeScript](../../../../typescript/docs/architecture.md)、[Python](../../../../python/docs/architecture.md)、[Rust](../../../../rust/docs/architecture.md)。原生验证覆盖兄弟/多级环、隐式 join、自等、并发接纳、已完成/消息即返、注册竞争、原期限/取消/撤权、单许可、关闭重开与原请求不重采样；源码外实际包消费和共同受控 fixture 验证相同公开行为。真实 Grow 的单次模型遵循证据不外推为 Solaris 或所有模型的遵循率。
