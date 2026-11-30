# v0.6.0 技术设计：通用 CompletionGate 结算裁决器、对话级 TaskBoard、子对话动态隔离钩子与原生 forkSession

## 1. 通用 `CompletionGate` 结算裁决器与运行期预设（`onBeforeSettle` & `settlePresets`）

1. **配置与预设模型**：
   - `CompletionPolicy` 在 `'open'`、`'collaborative'`、`'strict'` 三种模式下统一支持可选字段：
     - `onBeforeSettle?: SettlePolicyFn`：默认常驻结算门控回调；
     - `settlePresets?: Record<string, SettlePolicyFn>`：非空预设名到结算回调的映射表；
     - `maxSettleBounces?: number`：正安全整数（缺省 `5`），限制单个 `Turn` 内结算门控返回 `continue` 的最大次数。
   - `Directive` `BehaviorSet` 新增单例槽 `"settlePolicy"`（形态 `{ type: "settlePolicy", preset: string | null }`）：
     - 当 `preset` 为非空字符串时，`Joint Preflight` 校验其在目标对话 `Profile.completion.settlePresets` 中已注册，否则以 `400 invalid-directive` 拒绝；落盘写入 `conv:<cid>.activeBinding.settlePreset = preset`；
     - 当 `preset === null` 时，显式清除动态预设并标记 `activeBinding.settlePreset = null`（停用预设及默认门控，直至再次开启）；未出现该键时沿用 `Profile.completion.onBeforeSettle`。
2. **`CompletionGate` 执行次序与不变量**：
   - 第 ① 步：排空本轮在途调度工具与未消费迟到回执；
   - 第 ② 步：零采样等待直接活跃子对话收敛，期间随时响应外部 `interrupt`/`steer`/`cancel` 与可唤醒 `Inbox`；
   - 第 ③ 步：若 `mode === "strict"` 且候选为普通文本回复（未调用 `submit_turn_output`），按既有逻辑写入合成提醒并回流；
   - 第 ④ 步（`TaskBoard` 防悬空守卫）：若对话开启了 `taskBoard` 且 `requireCleanOnSettle !== false`，检查当前 `conv:<cid>:board` 是否仍存在 `status === "in_progress"` 的项；若存在且尚未对该黑板修订版 `rev` 发出过收口提醒，则将候选 `assistant` 回复（若有）与一条 `synthetic: true` 成对提醒记录（`completion_output_required`，提示收口 `in_progress` 项）原子落盘并回流 `BoundaryCommit -> Sampling`；
   - 第 ⑤ 步（宿主 `SettlePolicy` 裁决）：解析当前生效回调 `policyFn`（优先取 `activeBinding.settlePreset` 对应的 `settlePresets[preset]`；若 `settlePreset === null` 则不触发；若未设置 `settlePreset` 键则取 `onBeforeSettle`）。当 `policyFn` 存在时构造只读 `TurnSettleContext`（含 `candidate`、轮次计数、`bounceCount`、`conversationMetadata`、`taskBoard` 快照、`signal` 及绑定闭合前缀的 `probe` 闭包）并在提交锁外调用：
     - 调用返回期间若到达外部取消/打断或新唤醒信箱，立即放弃本次结算回流主循环；
     - 返回 `{ action: "settle", normalizedOutput? }`：进入终态提交（若提供 `normalizedOutput` 则作为本轮 `turn.output`），原子切回 `Idle`（或 `ephemeral -> Closed`）并发出唯一 `turn_completed`；
     - 返回 `{ action: "continue", feedback, source? }`：若 `bounceCount < maxSettleBounces`，递增本轮 `bounceCount`，将候选回复（若尚未落盘）与 `synthetic: true` 成对交互记录（工具名 `completion_settle_feedback`）单批原子落盘并回流 `BoundaryCommit -> Sampling`（**全程保持 `lifecycle: "active"`，绝不提前唤醒父 `conversation_observe(wait=true)`**）；若已达到 `maxSettleBounces` 上限则不再打回，按原候选安全结算完成；
     - 返回 `{ action: "pause", reason? }`：将候选回复（若尚未落盘）落盘并将对话置入 `lifecycle: "paused"`（`pauseReason: "host_pause"`），等待后续宿主 `steer` 恢复。

## 2. 可选对话级任务黑板（`TaskBoard`）与第 7 层增量投影

1. **三档渐进配置与存储键**：
   - `Profile.taskBoard?: boolean | { visibility?: "self" | "ancestors" | "tree", staleStepsReminder?: number, requireCleanOnSettle?: boolean, maxItems?: number }`：
     - `false` 或省略：禁用（不挂载 `task_board` 工具与 L4a 指引）；
     - `true`：等价于 `{ visibility: "tree", staleStepsReminder: 4, requireCleanOnSettle: true, maxItems: 24 }`；
     - 非法字段或越界数值（如 `maxItems < 1` 或 `> 100`，`staleStepsReminder < 0`）在 `defineProfile` 装配期拒绝。
   - 持久记录 `conv:<cid>:board`：
     - `{ conversationId, rev, updatedAt, lastUpdatedStep, lastUpdatedMsgSeq, activeHeadline, items: [{ id, title, status, note?, updatedAt }] }`；
     - `status` 取值集合：`["pending", "in_progress", "done", "blocked", "skipped"]`；`activeHeadline` 为当前所有 `in_progress` 项 `title` 以 `" · "` 连接的有界摘要（无 `in_progress` 项时为 `null`）；
     - `CreateSessionOptions.initialTasks` / `CreateConversationOptions.initialTasks` 若非空，在创建对话同一原子批次初始化 `conv:<cid>:board`（`rev = 1`）。
2. **第 1 车道 `ImmediateControl` 内置工具 `task_board`**：
   - `task_board` 列入全局 `RESERVED_TOOL_NAMES`，仅在对话开启 `taskBoard`（或允许跨对话协作读取黑板）时同源挂载 Schema 与 L4a 精简指引，允许与普通业务工具同批并行调用，零 `ConcurrentPool` 槽位占用；
   - `action: "update"`：校验 `items`（`1..=maxItems` 或空数组清空，每项 `id` 批内唯一、`title` 非空 `<= 240` 字符、`note <= 1000` 字符），单写原子更新本对话 `conv:<cid>:board`（`rev += 1`），同步发射 `WatchStream` `task_board` 事件；
   - `action: "read"`：可选传入目标 `conversationId`（省略读自身）；读取其他对话时按目标对话的 `visibility` 判定拓扑权限（`"self"` 拒绝一切跨对话读取；`"ancestors"` 仅允许目标的严格祖先读取；`"tree"` 允许同会话内未被拓扑策略隔离的其他对话读取），越权返回 `403 board-access-denied`。
3. **第 7 层尾部增量组装（100% Prefix KV Cache 保护）**：
   - 第 1–5 层 `system` 提示词绝不包含动态黑板内容；
   - 在 `BoundaryCommit` 组装出站请求末尾第 7 层增量时：
     - **跨压缩恢复**：若 `conv:<cid>:board` 非空，且当前分支已生效 `CompactionView.coveredThroughSeq >= board.lastUpdatedMsgSeq`（即最后一次 `task_board` 工具调用已被折叠进摘要），自动在尾部动态上下文附带当前完整 `<task_board rev="...">...</task_board>` 快照；
     - **步数过期轻推**：若存在 `in_progress` 项、`staleStepsReminder > 0` 且本轮距上次更新黑板已连续执行 `>= staleStepsReminder` 个工具步，在尾部动态上下文附带单行 `<task_board_notice reason="stale" steps="..." active="..."/>` 提醒；已最新则零字节注入。
4. **跨对话观测与宿主实时状态面**：
   - `conversation_observe` 的 `ObserveItem` 对满足目标 `visibility` 读权限的调用方自动附带 `activeHeadline` 与 `taskBoard`（`{ rev, total, done, inProgress, pending, blocked, skipped }`）；
   - `WatchStream` 新增实时事件 `{ type: "task_board", conversationId, commitSeq, rev, activeHeadline, summary, items }`；
   - `session.activity()` 与 `WatchStream` 首帧 `snapshot` 的每个对话项均投影 `activeHeadline: string | null` 与可选 `taskBoard` 计数摘要；`Session::task_board` / `ConversationHandle::task_board` 提供同步只读查询。

## 3. 子对话动态隔离钩子、全回调 `conversationMetadata` 齐平与 `DefaultProtocol` 导出

1. **`AgentServerOptions.resolveSpawnMetadata`**：
   - 当内置 `conversation_spawn` 创建子对话时，先在锁外（或预分配 `childConversationId` 后）调用可选宿主回调 `resolveSpawnMetadata({ sessionId, parentConversationId, parentMetadata, childConversationId, profileId })`；
   - 若回调返回非空对象，按 `<= 16 KiB` JSON 对象规则校验并绑定为子对话的 `metadata`；若未配置回调则沿用父对话 `metadata` 克隆；若显式返回 `null` 则子对话不绑定继承 `metadata`。模型参数依然严禁包含 `metadata`。
2. **全回调上下文透传与 `DefaultProtocol` 导出**：
   - 三语言的 `ApprovalEvaluationContext`、`TurnValidationContext` 与 `TurnSettleContext` 统一携带只读克隆的 `conversationMetadata`；
   - Rust 公开 `pub struct DefaultProtocol`（实现 `Protocol` trait，内部按 `provider.type` 委托内置三协议适配器），Python 在顶层 `solaris_agent` `__all__` 公开导出 `DefaultProtocol`，与 TypeScript `defaultProtocol` 形成一致的装饰器组合面。

## 4. 存储层原生跨会话分叉 `AgentServer.forkSession`

- `server.forkSession(sourceSessionId, { pointId?, newSessionId?, metadata? })`：
  1. 核验 `newSessionId` 合法且在当前 `dataDir` 中尚不存在（已存在返 `409 session-already-exists`）；
  2. 打开或读取源会话：若省略 `pointId`，要求源会话当前处于静止安全边界（无活跃对话、无未决交互或排队指令，否则返 `409 session-busy`）并取当前活动分支头 `head`；若指定 `pointId`，校验该安全点存在于源会话时间线（不存在返 `404 safe-point-not-found`）；
  3. 提取源会话沿目标安全点所在分支路径截至该 `commitSeq` 的持久记录切片，将 `session:meta.sessionId` 重写为全新 `newSessionId`（若传入 `metadata` 则更新会话及根对话 `metadata`，并重置任何不可跨会话共享的瞬态锁状态），写入新会话 `main.jsonl` 并 `fsync`；
  4. 扫描被引用附件，将源 `<source>.artifacts/` 下的不可变 `<sha256>` 与 `<sha256>.bin` 文件硬链接（跨设备回退原子复制）至 `<newSessionId>.artifacts/`，最后返回已打开就绪的新 `Session` 句柄。
