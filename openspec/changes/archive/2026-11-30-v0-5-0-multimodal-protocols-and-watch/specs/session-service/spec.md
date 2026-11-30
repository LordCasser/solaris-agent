## MODIFIED Requirements

### Requirement: Session 活动投影与范围观察
`Session` SHALL 提供同步活动快照查询与统一的有界事件流订阅 `watch`，支持按整会话或指定 `conversationId` 过滤观察以下事件族，且观察读取无需传入任何业务主体鉴权参数：
1. 订阅建立首帧立即推送当前已提交边界 `commitSeq` 的 `snapshot` 活动快照；
2. 模型流式采样期间推送瞬态增量预览 `delta`（区分 `text` 与 `reasoning`）；
3. 持久边界提交时推送轮次事件（`turn_started`、`turn_completed`、`turn_failed`、`turn_cancelled`）、对话状态与 11 相位跃迁（`conversation_state`）、工具状态变更（`tool`，不含完整参数与结果大载荷）及人工交互单变更（`interaction`）；
4. 领域工具调用 `report_progress` 时推送有界瞬态进度 `tool_progress`（摘要上限 512 字符，零日志落盘），以及成对的上下文压缩起止通知：`compaction_started`（统一携带 `{ type: "compaction_started", conversationId, trigger, snapshotSeq, focus? }`）与 `compaction_settled`（统一携带 `{ type: "compaction_settled", conversationId, trigger, compacted, status: "committed" | "noop" | "cancelled" | "failed", commitSeq?, viewId?, coveredThroughSeq?, beforeTokens?, afterTokens?, reason? }`；凡已发出 `compaction_started` 的运行即使被抢占取消也 MUST 成对发出 `compaction_settled`）；
5. 消费端落后超出有界观察缓冲（最多 128 条或 1 MiB）时，观察流 MUST 清空未交付缓冲并以结构化错误 `slow-observer`（503，携带 `details: { constraint: "observation", lastCommitSeq }`）显式结流，严禁静默丢弃事件；会话正常关闭或静止删除时清空缓冲并干净结束流。

#### Scenario: 按指定 conversationId 订阅子对话实时活动
- **WHEN** 根对话派生子对话 `C1` 并并发执行带 `report_progress` 的领域工具，宿主以 `conversationId: 'C1'` 订阅 `watch`
- **THEN** 订阅流首帧收到 `snapshot`，随后仅精确收到 `C1` 的 `turn_started`、`delta`、`tool`、`tool_progress` 与 `turn_completed` 事件，不混入根对话或其他兄弟对话事件

#### Scenario: 慢消费者超出缓冲预算收到带 lastCommitSeq 的 slow-observer 并重连恢复
- **WHEN** 观察者停止读取使待交付事件超出有界缓冲上限
- **THEN** 观察流抛出 `slow-observer` 错误且 `details.lastCommitSeq` 精确等于该观察者最后成功接收的已提交序号；重新调用 `watch` 立即获得最新 `snapshot`
