## MODIFIED Requirements

### Requirement: Session 实现依赖和显式重绑定
`Session` SHALL 采用 `SESSION_SCHEMA_VERSION = 5` 与实现指纹 descriptor `version = 5`（覆盖会话实际可达的核心 `Profile`［含 `toolPool`］、核心静态注册工具［含 `kind`/`group`/`delivery`］、模型目录项与 `workspaceInstructions`，不受无关全局配置与动态 `toolGroups` 异步增删影响）：
- **旧持久格式显式版本拒绝**：`openSession`、`forkSession` 与未打开会话只读 `deleteSession` 在加载 `Journal` 后 MUST **最先校验 `session:meta.schemaVersion !== 5`**（覆盖 `< 5` 如 `v0.7.0` 的 `schemaVersion = 4` 与未来 `> 5`，严格早于任何 `conversation:*` 解析），不匹配时立即以独立结构化错误 **`409 session-schema-unsupported`**（`details: { found, supported: 5 }`）明确拒绝，严禁误报 `503 corrupt-session`；
- **动态工具组豁免漂移锁定**：通过 `toolGroups` 异步加载、同 Schema 重连、更新或移除的扩展工具（含 `kind: 'mcp'` 工具）SHALL NOT 导致已打开或冷重启的 `Session` 进入 `409 implementation-incompatible`；历史冻结请求 `request:*` 与 `call:*` 自身保留原调用工具事实，冷恢复按原保守边界收口；
- **进程内显式热更新同步推进（严禁洗白冷开漂移）**：当宿主在运行中主动调用 `server.updateSurface(...)` 更新核心配置导致可达核心指纹变化时，仅对更新前**已处于 `compatible === true`** 的已打开会话，在已持有的会话 `commitMutex` 下同步追加落盘最新 `BINDING_KEY`（单会话写入失败通过返回值 `bindingFailures` 逐会话报告，保留原指纹），避免空闲会话下次操作自锁或未提交重启误判漂移；原本在冷开时已处于 `compatible === false` 的漂移会话 SHALL NOT 被 `updateSurface` 自动推进，仍须显式 `rebind()`。若核心热更落盘后进程崩溃并冷重启，`recover()` 按既有规则将普通中断活跃轮次保守收口为 `recovered-interrupted`，仅存的未过期 HITL 待决交互按宿主显式热更后的当前核心快照恢复等待并执行派发前 `toolFingerprint` 复核；
- **冷重启漂移门禁保持不变**：进程冷重启经 `openSession` 探测到核心实现指纹漂移（含会话引用的 `Profile` 已被删除）时，已打开的 `Session` 保持 `compatible: false`、历史可读与通用取消可用，SHALL NOT 静默用漂移实现恢复在途步骤；宿主在全部 `Conversation` 处于静止边界时调用显式 `rebind({ expectedCommitSeq, expectedHash })` 验证通过后原子更新绑定指纹（若所引用 Profile 不存在则 `rebind` 以 `404 profile-not-found` 拒绝）。

#### Scenario: 会话静止边界执行显式 rebind 后无缝接纳新轮次
- **WHEN** 宿主冷重启并升级核心工具定义导致指纹变化，确认会话静止后调用 `rebind` 并传入匹配的 `expectedCommitSeq`
- **THEN** 绑定指纹原子更新，历史已提交记录保持不变，后续新输入按新绑定正常执行

#### Scenario: 动态 MCP 组离线重启保持兼容，进程内核心热更同步落盘不自锁且不洗白冷开漂移会话，v0.7 旧日志报 409 session-schema-unsupported
- **WHEN** 用例 A：会话 S1 含 `mcp:github` 跑完一轮后重启且未加载 `mcp:github` 冷开；用例 B：空闲且 `compatible: true` 的 S2 经历 `updateSurface({ workspaceInstructions: 'v2' })` 后直接提交新轮次并重启，而冷开已 `compatible: false` 的 S3 同时在场；用例 C：尝试打开 `schemaVersion = 4` 的旧日志
- **THEN** 用例 A 中 S1 保持 `compatible: true`；用例 B 中 S2 的 `BINDING_KEY` 同步落盘、提交与重启均保持 `compatible: true`，而 S3 保持 `compatible: false` 不被洗白；用例 C 明确返回 `409 session-schema-unsupported`（`found: 4, supported: 5`）

### Requirement: 绑定切换与输入冻结
`Session` 与各 `Conversation` SHALL 支持在不重建会话的前提下显式重绑（`rebind`）、热刷新 `HostSurface` 或切换声明式绑定配置。核心配置（`providers`/`profiles`/`coreTools`/`workspaceInstructions`）在**轮次接纳（Turn Start）时**锁定快照贯穿全轮，防止轮次中途核心策略突变；动态 `toolGroups` 与三层会话覆盖层在每次 `BoundaryCommit` 生效；已经冻结落盘的模型请求快照 MUST 保持其出生时的模型身份、系统提示词与激活工具 Schema 不变，且各对话的工具集合始终受其 `toolPool`（默认 `'locked'`，或业务声明的 `'dynamic'`）与三层会话覆盖栈约束。

#### Scenario: 轮次边界切换 Profile 不篡改已冻结历史请求
- **WHEN** 宿主在对话运行期间调用 `server.updateSurface` 更新核心 `completion.mode` 与动态工具组，随后对话结束本轮并开启下一轮
- **THEN** 进行中的轮次保持原核心策略与已冻结历史请求不变（动态工具组在下次 `BoundaryCommit` 生效），新一轮接纳时采用更新后的核心快照

### Requirement: Session 活动投影与范围观察
`Session` SHALL 提供同步活动快照查询与统一的有界事件流订阅 `watch`，支持按整会话或指定 `conversationId` 过滤观察以下 14 类事件族，且观察读取无需传入任何业务主体鉴权参数：
1. 订阅建立首帧立即推送当前已提交边界 `commitSeq` 的 `snapshot` 活动快照（其中每个对话活动项包含 `activeHeadline: string | null` 及可选 `taskBoard` 进度计数摘要，直接反映“某对话正在进行某事务”）；
2. 模型流式采样期间推送瞬态增量预览 `delta`（区分 `text` 与 `reasoning`）；
3. 持久边界提交时推送轮次事件（`turn_started`、`turn_completed`、`turn_failed`、`turn_cancelled`）、对话状态与 11 相位跃迁（`conversation_state`）、工具状态变更（`tool`，不含完整参数与结果大载荷）、人工交互单变更（`interaction`）以及对话任务黑板变更（`task_board`，携带 `{ type: "task_board", conversationId, commitSeq, rev, activeHeadline, summary, items }`）；
4. 领域工具调用 `report_progress` 时推送有界瞬态进度 `tool_progress`（摘要上限 512 字符，零日志落盘），以及成对的上下文压缩起止通知：`compaction_started`（统一携带 `{ type: "compaction_started", conversationId, trigger, snapshotSeq, focus? }`）与 `compaction_settled`（统一携带 `{ type: "compaction_settled", conversationId, trigger, compacted, status: "committed" | "noop" | "cancelled" | "failed", commitSeq?, viewId?, coveredThroughSeq?, beforeTokens?, afterTokens?, reason? }`；凡已发出 `compaction_started` 的运行即使被抢占取消也 MUST 成对发出 `compaction_settled`）；
5. 对话有效工具池因 `server.updateSurface` 或 `session.setOverrides` 发生实质变化时，按对话推送有界瞬态事件 `tools_changed`（携带 `{ type: "tools_changed", conversationId, generation, overridesRev, addedGroups, removedGroups, disabledGroups, enabledGroups, addedTools, removedTools }`，计入统一 128 条 / 1 MiB 观察缓冲预算，绝不包含工具参数、凭证、启动命令或环境变量）；
6. 消费端落后超出有界观察缓冲（最多 128 条或 1 MiB）时，观察流 MUST 清空未交付缓冲并以结构化错误 `slow-observer`（503，携带 `details: { constraint: "observation", lastCommitSeq }`）显式结流，严禁静默丢弃事件；会话正常关闭或静止删除时清空缓冲并干净结束流。

#### Scenario: 按指定 conversationId 订阅子对话实时活动
- **WHEN** 根对话派生子对话 `C1` 并并发执行带 `report_progress` 的领域工具（及可选 `task_board` 更新），宿主以 `conversationId: 'C1'` 订阅 `watch`
- **THEN** 订阅流首帧收到 `snapshot`，随后仅精确收到 `C1` 的 `turn_started`、`delta`、`tool`、`tool_progress`（及可选 `task_board`）与 `turn_completed` 事件，不混入根对话或其他兄弟对话事件

#### Scenario: 动态加载或会话禁用 MCP 工具组时观察流按对话即时收到有界 tools_changed 事件
- **WHEN** 宿主已订阅 `session.watch({ conversationId: 'main' })`，随后调用 `server.updateSurface({ toolGroups: { 'mcp:github': ... } })` 再调用 `session.setOverrides({ toolGroups: { 'mcp:github': 'disabled' } })`
- **THEN** 观察流依次收到两条带 `conversationId: 'main'` 及递增 `generation`/`overridesRev` 的 `tools_changed` 瞬态事件（前者含 `addedGroups: ['mcp:github']`，后者含 `disabledGroups: ['mcp:github']`），且不泄露任何外部命令或凭证

#### Scenario: 慢消费者超出缓冲预算收到带 lastCommitSeq 的 slow-observer 并重连恢复
- **WHEN** 观察者停止读取使待交付事件超出有界缓冲上限
- **THEN** 观察流抛出 `slow-observer` 错误且 `details.lastCommitSeq` 精确等于该观察者最后成功接收的已提交序号；重新调用 `watch` 立即获得最新 `snapshot`
