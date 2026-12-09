## ADDED Requirements

### Requirement: WatchStream 事件过滤、无损增量合并与有界配置
在 `session-service@1.2.0` 中，`Session.watch`、`ConversationHandle.watch` 与 `AgentServer` 装配入口 SHALL 通过三项正交机制解耦观察订阅、瞬态流式压力与有界缓冲（保持 `1.x` 完全后向兼容，零值/省略参数行为与 `1.1.x` 完全一致，且不影响 `SESSION_SCHEMA_VERSION = 7`、`implementationHash` v7 或持久化日志格式）：

1. **订阅期事件类型过滤（`includeTypes` / `excludeTypes`）**：
   - 支持针对全部 **19 个规范事件判别值**（`snapshot`、`activity`、`delta`、`turn_started`、`turn_completed`、`turn_failed`、`turn_cancelled`、`conversation_state`、`conversation_binding`、`tool`、`usage`、`attempt_retry`、`tool_progress`、`interaction`、`task_board`、`compaction_started`、`compaction_settled`、`tools_changed`、`skills_changed`）声明白名单 `includeTypes` 或黑名单 `excludeTypes`，二者互斥（同时传入报 `400 invalid-input`）；重复项自动去重。
   - 严禁传入未知事件类型、空 `includeTypes` 或排除全部 19 类事件的 `excludeTypes`（均报 `400 invalid-input`）；`"activity"` 在四语言过滤校验中统一合法（保留既有发布策略，未订阅 `"activity"` 时跳过活动视图投影）。
   - `snapshot` 遵循统一过滤不变量（交付的每一帧均满足 `event.type ∈ allowedTypes`）：当 `snapshot` 被 `excludeTypes` 排除或未包含在 `includeTypes` 中时，不投影亦不入队首帧 `snapshot`，但仍对显式传入的 `conversationId` 校验存在性（不存在报 `404 conversation-not-found`）。
   - 扇出前按位掩码短路跳过未订阅事件（零订阅者订阅 `delta` 时跳过 `delta` 事件构造与锁竞争，但采样层 MUST 继续维护 `deltaTracker` 与 `hadDelta` 语义以保证重试与 `attempt_retry.hadDelta` 执行不变量不受观察订阅影响）。
2. **可选无损按对话流因果屏障 `delta` 合并（`coalesceDeltas`，默认 `false`）**：
   - 当 `coalesceDeltas: true` 时，对于同一观察者队列中尚未出队的合法 `delta`（无 `commitSeq`、非空 `conversationId`/`requestRef`、`attempt >= 1`、`kind ∈ {"text", "reasoning"}`、非负整数 `blockIndex`、字符串 `text`），若新到达的 `delta` 拥有完全相同的六元组 `(conversationId, turnId, requestRef, attempt, kind, blockIndex)` 且在该 `delta` 之后队列中未插入该 `conversationId` 的任何其他事件或会话级无 `conversationId` 事件（如 `snapshot`/会话级 `activity`），SHALL 就地无损拼接 `text` 并将 `sequence` 更新为最新高水位值；任何同对话非合并事件或会话级事件均立即清除对应因果屏障，确保 `delta(attempt=1) -> usage(attempt=1) -> attempt_retry -> delta(attempt=2) -> turn_completed` 等单对话因果顺序严格不变。
   - 合并判断先于条目数上限校验（不增加槽位），且 MUST 在实际修改队列项之前按新分片 UTF-8 JSON 增量字节数校验 `queuedBytes + addedBytes <= maxQueueBytes`；超限时清空队列并以 `503 slow-observer` 显式结流。
3. **两级有界队列配置与严格边界校验**：
   - `AgentServerOptions.watch`（可选服务端默认值）仅接受传输与背压参数：`maxQueueItems`（默认 `128`，硬范围 `[1, 16_384]`）、`maxQueueBytes`（默认 `1_048_576`，硬范围 `[1_024, 67_108_864]`）与 `coalesceDeltas`（默认 `false`）；在 `createAgentServer` 触碰磁盘、加锁、连接 MCP 或绑定 `SkillLoader` 之前同步校验，非法配置报 `400 invalid-server-config`。
   - 单次订阅 `WatchOptions` 可覆盖 `maxQueueItems`、`maxQueueBytes`、`coalesceDeltas`（解析优先级：`subscription ?? serverDefault ?? sdkDefault`，显式 `false` 覆盖服务端 `true`），非法值报 `400 invalid-input`；首帧 `snapshot` 若被订阅则无条件入队（即使单帧体积大于较小的 `maxQueueBytes`），后续入队严格执行 `count < maxQueueItems` 与 `queuedBytes + evBytes <= maxQueueBytes`。
   - 四语言统一 `lastCommitSeq` 不变量：观察者初始 `lastDeliveredSeq = 0`，仅在实际交付携带 `commitSeq` 的帧后推进；未读缓冲帧（含未读 `snapshot`）与被过滤掉的提交事件均不推进 `lastCommitSeq`。

#### Scenario: 后台编排器排除 delta 观测多子代理并发执行零 slow-observer 且保留重试 hadDelta 语义
- **WHEN** 宿主以 `excludeTypes: ["delta"]` 订阅整会话（根对话 + 3 个并行高速流式子代理产生上千条 `delta` 与一次流中重试 `attempt_retry`）
- **THEN** 观察流首帧收到 `snapshot`，后续收到全部 `turn_*`、`usage`、`tool`、`attempt_retry`（`hadDelta: true`）、`conversation_state` 与 `conversation_binding` 事件，收到 `0` 条 `delta`，全程不触发 `503 slow-observer`

#### Scenario: 多子代理交错流式开启 coalesceDeltas 无损保序并在超字节上限时精确熔断
- **WHEN** 宿主以 `maxQueueItems: 16`、`coalesceDeltas: true` 订阅整会话并在暂停消费期间由 4 个并发对话交错发送数百条 `delta`、`reasoning -> text` 切换、`usage`、`attempt_retry` 与 `turn_completed`；另一订阅以较小 `maxQueueBytes` 持续积压 `delta` 直至超字节上限
- **THEN** 前者零 `slow-observer`，每个 `(conversationId, turnId, requestRef, attempt, kind, blockIndex)` 拼接后的文本逐字节无损、单调递增 `sequence` 且严格保持单对话因果顺序；后者在超字节上限前不修改队列并精确返回 `503 slow-observer`（`details.lastCommitSeq` 等于最后已交付提交序号）

#### Scenario: 服务端默认配置与单订阅覆盖及严格参数校验
- **WHEN** 宿主以非法 `watch` 配置调用 `createAgentServer`，或以合法 `watch: { maxQueueItems: 512, maxQueueBytes: 4194304, coalesceDeltas: true }` 启动后，分别以默认选项、局部覆盖选项（`coalesceDeltas: false`）及非法选项（同时传 `includeTypes` 与 `excludeTypes`、空 `includeTypes`、未知事件类型、越界 `maxQueueItems`/`maxQueueBytes`）调用 `Session.watch` / `ConversationHandle.watch`
- **THEN** 非法服务端配置在零磁盘与锁副作用下报 `400 invalid-server-config`；合法默认订阅继承服务端配置、单订阅显式参数精确覆盖而不影响其他订阅者；非法订阅参数报 `400 invalid-input`；重启会话修改 `AgentServerOptions.watch` 保持 `compatible: true` 与按位一致 `implementationHash` v7
