## MODIFIED Requirements

### Requirement: 显式有界普通工具批并行
任意 `Conversation` 的普通业务工具并发度 SHALL 严格受其声明的 `maxConcurrentTools`（缺省为 `1`）与 `serialTools` 约束，并由统一的单一自动重叠五车道 `ToolScheduler` 调度执行：
- 空出的并发槽位可在同批排队项及跨步新批项之间无缝自动补位执行，任何时刻同一 `Conversation` 处于宿主执行中的 `ConcurrentPool` 普通业务工具数 SHALL NOT 超过 `maxConcurrentTools`；
- 当 `maxConcurrentTools = 1` 时，普通业务工具严格按单槽位依次执行，单调用批次在完成后 `0ms` 立即闭合回执且零动态状态通知。

#### Scenario: 跨步重叠补位严格遵守 maxConcurrentTools 上限
- **WHEN** 对话启用 `toolScheduling` 且 `maxConcurrentTools = 3`，第 1 步留下 1 个慢工具在后台运行，第 2 步模型又发出 4 个独立工具调用
- **THEN** 调度器立即利用剩余 2 个空闲槽位启动前 2 个新工具，其余 2 个进入排队，宿主侧同时运行数始终不超过 `3`

### Requirement: 停止传播与收尾
当 `Conversation` 因取消指令、单轮配额到期或会话关闭触发停止时，`ToolScheduler` SHALL 立即清空未派发队列、唤醒所有 `SuspendedWait` 挂起项、向需要中止的在途工具广播 `AbortSignal`，并在单一 `SessionJournal` 收口批次内为所有尚未配对的 `tool_call_id` 补齐合法终态回执，确保对话历史在任何停止路径下均满足 `assistant(tool_calls)` 与 `role: 'tool'` 的 100% 配对完整性。

#### Scenario: 混合包含在途池任务与挂起等待任务时收到取消指令一次性干净收口
- **WHEN** 对话同时拥有 1 个运行中的 `ConcurrentPool` 工具、1 个排队的池工具与 1 个挂起的 `SuspendWait` 等待调用，此时收到级联 `cancel`
- **THEN** 排队项标记未执行取消、挂起等待立即唤醒返回取消、运行项中止收口，三者均获得各自唯一的配对 `role: 'tool'` 回执后对话安全停稳
