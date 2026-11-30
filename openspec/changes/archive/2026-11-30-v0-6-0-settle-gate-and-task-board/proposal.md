# 架构演进 v0.6.0：通用 CompletionGate 结算裁决器、可选对话级任务黑板（TaskBoard）、动态子对话隔离钩子、协议可组合性与原生跨会话分叉

## Why

在 `0.5.0` 交付内置三协议、多模态图片块、12 事件有界 `WatchStream` 与宿主 `postEvent` 后，站在通用云端业务服务与本地多代理编码工具的 **SDK 外部消费者视角**审视，仍存在四类制约高层场景自由组装的结构性缺口：

1. **缺乏不假进 `Idle` 的通用轮次结算门控以支撑多样化 `Goal` 模型**：不同应用对自治目标闭环（`Goal`）的定义截然不同（TDD 测试门控、旁路裁判打分收敛、黑板清零验收或跨轮里程碑巡航）。`0.5.0` 的 `CompletionPolicy.validate` 仅在 `'strict'` 模式下模型调用 `submit_turn_output` 时生效；在 `'open'` 或 `'collaborative'` 模式下若仅靠宿主外部监听 `turn_completed` 再发 `postEvent`，对话会先错误落入 `Idle` 并发出完成事件，导致 `whenIdle()` 提前解析、正在 `conversation_observe(wait=true)` 挂起等待的父对话被半成品提前唤醒。
2. **缺乏可选、保 KV Cache 且跨对话可读的“任务黑板（`TaskBoard`）”与语义级实时状态面**：长程多步推理与多智能体树协作需要对话维护结构化待办事务，供有权限的协作者/父对话零采样获知进展，并向宿主 UI 实时提供“某对话正在进行某事务”的语义标题（而不仅是底层相位与调用次数）；同时必须避免写入 `system` 提示词击穿前缀缓存、解决模型连续执行工具忘记更新状态或上下文压缩折叠掉历史待办的问题。
3. **并发子对话隔离缺少宿主动态派生钩子，且回调上下文与协议装饰器在三语言间不对称**：`0.5.0` 为防 Confused Deputy 禁止模型在 `conversation_spawn` 传 `metadata` 并静态克隆父 `metadata`，导致模型并发派生多个子代理时被迫共享同一 `worktree` / 沙盒而无法由宿主按子对话动态分配独立隔离环境；同时 Rust/Python 的 `ApprovalEvaluationContext` 与三语言的 `TurnValidationContext` 漏传了 `conversationMetadata`，Rust/Python 也未像 TypeScript 一样公开导出 `DefaultProtocol` 供用户编写薄层协议中间件。
4. **跨会话 `/fork` 依赖目录复制无法覆盖云端多会话宿主且破坏内部 `sessionId` 一致性**：单卷目录克隆仅适用于本地 CLI 且遗留内部 `session:meta.sessionId` 与外部标识错位，共享同一 `dataDir` 的云端多会话 `AgentServer` 需要存储层原生的安全点分叉原语 `forkSession`。

## What Changes

- **通用 `CompletionGate` 结算裁决器与运行期预设切换（`conversation-runtime@0.3.0`、`async-execution-engine@0.3.0`）**：
  - `CompletionPolicy`（全模式 `'open' | 'collaborative' | 'strict'`）新增可选 `onBeforeSettle`、`settlePresets` 与防死循环上限 `maxSettleBounces`（默认 `5`）；
  - `TurnSettleContext` 暴露候选产出、轮次计量、`bounceCount`、`conversationMetadata`、`taskBoard` 快照及零污染 `probe()` 快捷入口，支持三态裁决：`settle`（正式完成）、`continue`（同轮注入 `synthetic: true` 成对回执无缝回流 `BoundaryCommit -> Sampling`，零伪造 `role: "user"`、不假进 `Idle`、不误唤醒父 `observe`）与 `pause`（安全驻留 `Paused`）；
  - `Directive` 新增正交槽 `{ type: "settlePolicy", preset: string | null }`，支持运行期原子开启、切换或关闭命名结算策略预设并跨崩溃恢复持久化。
- **可选对话级任务黑板 `TaskBoard` 与实时语义状态面（`tool-conversations@0.6.0`、`conversation-delegation@0.5.0`、`session-service@0.6.0`）**：
  - `Profile` 新增三档渐进配置 `taskBoard?: boolean | TaskBoardOptions`（默认关闭零开销；`taskBoard: true` 默认 `visibility: "tree"`、`staleStepsReminder: 4`、`requireCleanOnSettle: true`、`maxItems: 24`），`CreateSessionOptions` / `CreateConversationOptions` 支持可选 `initialTasks`；
  - 单写正交持久记录 `conv:<cid>:board` 与第 1 车道 `ImmediateControl` 内置工具 `task_board`（`update | read`），天然支持 `timeline.rewind()` 分支回滚与 `recover()` 恢复；
  - 严守 Prefix KV Cache：黑板状态绝不拼入第 1–5 层 `system` 前缀，仅在第 7 层尾部按需注入步数过期轻推（`<task_board_notice reason="stale"/>`）与压缩折叠后的权威快照恢复，并在 `CompletionGate` 拦截未收口的悬空 `in_progress` 事务；
  - 对外与跨对话感知：`conversation_observe` 按拓扑可见性携带 `activeHeadline` 与 `taskBoard` 摘要；`WatchStream` 新增实时事件 `task_board`（共 13 类标准事件）；`session.activity()` / 首帧 `snapshot` 新增 `activeHeadline` 与 `taskBoard` 摘要；`Session` / `ConversationHandle` 提供零副作用 `taskBoard()` 读取。
- **子对话动态隔离钩子与三语言扩展缝齐平（`conversation-runtime@0.3.0`、`conversation-delegation@0.5.0`、`tool-conversations@0.6.0`）**：
  - `AgentServerOptions` 新增可选宿主钩子 `resolveSpawnMetadata`（模型 `conversation_spawn` 仍严禁直写 `metadata`，宿主钩子可按子对话动态分配独立沙盒/工作树，省略时默认继承父 `metadata`）；
  - 三语言 `ApprovalEvaluationContext`、`TurnValidationContext` 与 `TurnSettleContext` 统一透传只读 `conversationMetadata`；
  - Rust 与 Python 对齐 TypeScript 公开导出 `DefaultProtocol`，支持用户编写薄层协议装饰器复用内置三协议适配器。
- **存储层原生跨会话安全点分叉 `forkSession`（`session-service@0.6.0`）**：
  - `AgentServer` 新增 `forkSession(sourceSessionId, { pointId?, newSessionId?, metadata? })`，从静止会话或指定历史安全点派生拥有全新独立 `session:meta.sessionId` 的会话并硬链/复制被引用的不可变 `<sha256>` 附件。

## Impact

- **版本与共同 Schema**：整体版本与 TypeScript、Python、Rust 包版本同步升至 **`0.6.0`**；`conversation-runtime` 升至 `0.3.0`，`async-execution-engine` 升至 `0.3.0`，`tool-conversations` 升至 `0.6.0`，`conversation-delegation` 升至 `0.5.0`，`session-service` 升至 `0.6.0`（其余 7 项共同 Schema 保持不变）。
- **兼容性**：新增字段与钩子全部可选，未开启 `taskBoard` 或 `onBeforeSettle` 的既有 `0.5.0` 配置与会话数据卷零开销直接兼容；`task_board` 加入内置保留工具名列表。
