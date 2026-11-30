## MODIFIED Requirements

### Requirement: 全局注册与分层工具选择
SDK SHALL 提供全局业务领域工具与 MCP 工具源注册表（`registeredTools`），其中每个业务工具可额外声明可选 `usagePrompt`。`Profile.tools` 从全局注册表中选择允许的业务工具子集；子 `Conversation` 创建时，其有效业务工具上限 `birthTools` SHALL 冻结为父对话 `birthTools` 与子 `Profile.tools` 的交集。系统内置工具名（`submit_turn_output`、`read_artifact`、`search_tools`、`search_skills`、`load_skill`、`recall_context`、`conversation_*`、`background_task`、`ask_user`、`task_board`）为保留标识，宿主重复注册同名业务工具时 SHALL 在装配期拒绝。

#### Scenario: 注册与内置保留名冲突的业务工具被拒绝
- **WHEN** 宿主尝试注册名为 `submit_turn_output` 或 `task_board` 的自定义工具
- **THEN** 装配期立即抛出保留名称冲突错误

## ADDED Requirements

### Requirement: 可选对话级任务黑板（TaskBoard）与第 7 层增量投影及即时更新守卫
SDK SHALL 在 `Profile` 上支持三档渐进式的可选任务黑板配置 `taskBoard?: boolean | TaskBoardOptions`（省略或 `false` 时零工具 Schema、零提示词注入、零持久开销；`taskBoard: true` 默认启用 `{ visibility: 'tree', staleStepsReminder: 4, requireCleanOnSettle: true, maxItems: 24 }`），并在 `CreateSessionOptions` 与 `CreateConversationOptions` 支持可选初始任务列表 `initialTasks`：
- 开启后，运行时 SHALL 同源挂载运行于第 1 车道 `ImmediateControl`（零 `ConcurrentPool` 槽位占用、允许与普通业务工具同批并行调用）的内置工具 `task_board`（支持 `action: 'update'` 单写原子更新本对话 `conv:<conversationId>:board` 记录并递增 `rev`、计算 `activeHeadline`，以及 `action: 'read'` 读取自身或经拓扑可见性授权的其他对话黑板）及第 4a 层指引；
- `conv:<conversationId>:board` MUST 通过 `SessionJournal` 单写持久化（每项状态属于 `pending | in_progress | done | blocked | skipped`），使 `timeline.rewind` 分支回滚与 `recover` 崩溃恢复自动还原对应历史节点的精确黑板状态；
- 为严格保护远端 Prefix KV Cache，黑板动态内容 SHALL NOT 写入第 1–5 层 `system` 提示词前缀，而 MUST 仅在 `BoundaryCommit` 第 7 层尾部增量区按需注入：① 当存在 `in_progress` 项且连续执行 `>= staleStepsReminder` 步工具未更新黑板时附带极短 `<task_board_notice reason="stale"/>` 提醒（已更新则零字节注入）；② 当 `CompactionView` 覆盖折叠了最后一次 `task_board` 调用所在单元后自动补投一次当前权威黑板快照；
- `Session` 与 `ConversationHandle` SHALL 提供零副作用同步只读方法 `taskBoard()` 返回当前对话黑板快照。

#### Scenario: 开启任务黑板后保持前缀缓存恒定并在跨压缩与过期步数时自动轻推恢复
- **WHEN** 对话配置 `taskBoard: true`，模型在工具批次中伴随调用 `task_board` 登记 3 项任务并将第 1 项标为 `in_progress`，随后执行区间压缩折叠了该步并连续调用 4 步业务工具未更新黑板
- **THEN** 全程 `system` 与 `tools` 前缀逐字节不变，压缩后的下一步第 7 层自动还原完整黑板状态，第 4 步后第 7 层附带 `stale` 轻推提醒，且 `timeline.rewind` 可将黑板精确回滚至早期修订版
