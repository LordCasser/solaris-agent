# Change: v0.8.0 动态 Host Surface 热更新、中性工具池（ToolPool）、三层会话覆盖栈与可配置 Sideband 工具模式

## Why

1. **装配期静态表面阻断异步工具加载与配置热重载**：当前 `createAgentServer` 一次性同步连接全部 `mcpSources` 并固化 `providers`、`profiles`、`registeredTools`、`workspaceInstructions` 与 `knowledge`；会话与驱动器构造时按值捕获静态映射。交互式宿主（如多终端本地编程 Agent Grow）需要秒级启动后在后台并发加载多个 MCP Server、运行中热重载模型/配置/提示词与 `SKILL.md`、以及单 MCP 故障隔离与同 Schema 重连刷新，不能因热更新迫使宿主停机 `close/open/rebind`。
2. **`birthTools` 将特定策略耦合进了内核概念**：此前以 `birthTools` 命名并将对话工具边界硬编码为“出生时刻的静态工具名列表”，导致动态加载的扩展工具在根对话也被 `403 tool-outside-birth-scope` 拦截。工具池本身应是中性内核机制，具体是**锁止（`locked`，默认）**还是**跟随宿主动态刷新（`dynamic`）**应由使用 SDK 的业务决定，而委派派生时保持单调不扩张。
3. **工具体系缺少统一本体与来源枚举**：MCP 工具与本地函数工具在执行、校验、配对、恢复与延迟发现语义上本属同一“工具”概念，仅需在“系统内置工具 vs 使用者注册工具”之上给注册工具补充中性元数据（`kind` 如 `'custom' | 'mcp'`、`group` 与 `delivery`），既保持内核机制唯一，又方便宿主按 `kind` / `group` 枚举与批量治理。
4. **缺少抗热重载的会话级覆盖层（内存态 vs 会话持久态 vs 全局落盘）**：当用户在运行中禁用某个 MCP 时，需要明确区分“仅在当前会话禁用（停留于进程内存重写或仅写当前 `SessionJournal`，不触碰宿主全局配置文件）”与“全局禁用（由宿主落盘至全局配置文件并刷新 `AgentServer`）”；若宿主直接原地修改内存中的全局配置对象，下一次全局配置热重载会静默覆盖当前会话的禁用状态。
5. **动态工具变动与 `sideband` 的 KV Cache / 协议边界尚未闭环**：
   - 运行中工具增减需要以不破坏 Prompt Prefix KV Cache（Anthropic Breakpoint #1/#2/#3 与 Extended Thinking）的方式在下一轮上下文末尾自动告知模型；
   - `sideband`（含 `probe` / `compaction`）目前硬编码透传 `tools + tool_choice: 'none'`，当旁路切至不同/更小模型或对接不支持 `tool_choice: 'none'` 的网关时缺少彻底省略 `tools` 的可配置形态。

## What Changes

- **前置依赖**：建立在 `v0.7.0` 声明式存储布局与会话级排他锁（[2026-11-30-v0-7-0-storage-layout-and-session-locks](../archive/2026-11-30-v0-7-0-storage-layout-and-session-locks/proposal.md)）及 `v0.4.0–v0.6.0` Layers 1–5 统一运行时之上；对应扩展 PRD `C-01/C-04/C-07/W-01/I-01/I-03/R-03`。
- **1. 统一工具本体论、核心/组严格分区与只读枚举视图**：
  - 全部工具统一归属单一抽象：`owner: 'system' | 'registered'`；使用者注册工具支持中性元数据 `kind`（默认 `'custom'`，MCP 工具为 `'mcp'`）、`group` 与 `delivery`（`'eager' | 'deferred'`）。
  - **核心工具与动态工具组严格正交**：`registeredTools`（含装配期 `mcpSources`）归属保留组 `'default'` 并纳入核心实现指纹，`Profile.tools` / `deferredTools` / `toolScheduling.serialTools` 仅允许引用核心工具；动态工具组通过 `toolGroups`（`createAgentServer` 与 `updateSurface` 均支持）声明，键必须符合严格 ASCII 语法且禁止为 `'default'`，显式定义 `ToolGroupUpdate = { tools, kind?, delivery?, enabled? }`，动态组工具仅经 `Profile.toolPool.groups` 接入。
  - 提供只读枚举查询 `server.listTools(filter?)` 与 `session.listTools(conversationId?, filter?)`（缺省取前台对话，返回 6 态 `status`、`overrideScope` 与 `admitted`）。
- **2. 中性 `ToolPool` 取代 `birthTools`（默认 `'locked'`）**：
  - `Profile` 新增可选 `toolPool: { mode?: 'locked' | 'dynamic' (默认 'locked'), groups?: string[], dynamicDelivery?: 'deferred' | 'eager' (默认 'deferred'), discovery?: 'auto' | 'always' (默认 'auto') }`。
  - `ConversationRecord` 以中性 `toolPool`（`{ mode: 'locked', tools }` | `{ mode: 'dynamic', allowedTools?, allowedGroups? }`）取代 `birthTools`；`activeBinding.tools` 改为可选（缺省跟随 `toolPool`，数组显式收窄，`Directive({ type: 'tools', tools: null })` 解除收窄）；原错误码 `tool-outside-birth-scope` 中性化为 `tool-outside-pool`（403）。
  - 模型委派派生（`conversation_spawn`）基于父对话工具池边界（不含内存覆盖与临时收窄）严格单调收敛：`locked` 父不可派生 `dynamic` 子；`dynamic` 子对话强制物化 `allowedTools` 与规范前缀交集 `allowedGroups`；显式传 `tools` 收窄时强制收敛为 `locked`；`reparent` 永不扩张。
- **3. 单一原子热更新入口 `server.updateSurface(patch)` 与版本化 `HostSurfaceSnapshot`**：
  - `AgentServer` 仅新增**一个**原子热更新函数 `updateSurface(patch)`（内部串行、统一锁序 `update_mutex -> 会话 commitMutex(按 sessionId 序) -> 快照写锁` 防跨语言死锁）。
  - 区分「执行体闭包刷新」与「可观察语义变更」：规范描述等价但函数引用变化（如 MCP 同 Schema 重连）时，仍原子发布新快照安装新执行体并返回 `retired` 排空 Promise，同时 `changed: false` 且不发 `tools_changed` / `<tool_changes>`。
  - **两档生效粒度 + 同步推进 `BINDING_KEY`**：核心配置（`providers`/`profiles`/`coreTools`/`workspaceInstructions`）在**轮次接纳时**锁定快照贯穿全轮，发布时仅对原本 `compatible === true` 且核心指纹变化的已打开会话在其 `commitMutex` 下同步落盘 `BINDING_KEY`（严禁洗白冷开不兼容会话，失败逐会话记入 `bindingFailures`）；动态 `toolGroups` 与会话覆盖层在每次 `BoundaryCommit` 生效；删除被全分支引用或排队 `PendingDirective` / `pendingSpawn` 引用的 Profile 或 Model 一律拒绝（`409 surface-in-use` / `409 model-in-use`）。
  - `refreshOpenSessionSkills: true` 采用两阶段预写（先严格验证所有声明技能可读并为全打开会话写临时文件 + `fsync`，空技能集同样覆盖旧文件；全部成功后再发布快照并逐会话原子 `rename` 与切换内存快照）。
- **4. 三层配置覆盖栈（`Session` 会话覆盖层）**：
  - `Session` 提供 `setOverrides(patch, { scope?: 'memory' | 'session' })`（默认 `'memory'`）与 `overrides()`，支持对 `toolGroups` 与单 `tools` 设置三态 `'disabled' | 'enabled' | 'inherit'`（拒绝系统保留名与 `'default'` 组键报 `400 invalid-override`，允许预先声明尚未到达的组/工具名）。
  - 优先级：`Layer 3 (Session 纯内存)` > `Layer 2 (Session Journal 持久)` > `Layer 1 (Server HostSurface)`。`locked` 对话同样遵守服务器级组禁用且不可被 `'enabled'` 突破白名单；`dynamic` 对话匹配 `allowedGroups` 时允许会话覆盖层以 `'enabled'` 启用服务器 `enabled: false` 的待命（standby）组；工具级 `'enabled'` 仅抵消下层工具级 `'disabled'`，不可绕过已关闭的整组。
- **5. 保护 KV Cache 的 Layer 7 尾部增量 `<tool_changes>` 通知、稳定前缀序与在途竞态收口**：
  - 保留既有 Layer 4b 注入已激活/已准入工具的 `usagePrompt`（避免 8 KiB 回执超限与压缩丢失指引；推荐 `discovery: 'always'` + `deferred` 保障异步 MCP 加载期间 100% 缓存稳定）；固定出站 `tools` 四段确定性排序（已准入延迟工具严格按 Journal 物理 `commitSeq` 顺序纯推导，彻底消灭 Rust `BTreeMap` 重启洗牌）。
  - `FrozenRequest` 统一 `layer7Notices: { name, callId, content }[]`（固定序 `[task_board_notice, tool_changes_notice]`），预算估算与 `providerRequest` 共用单一投影；三语言 `anthropic-messages` 改为 `while` 循环剥离全部末尾 Layer 7 合成对，在 Breakpoint #3 与 Extended Thinking 检查后再按序折叠至末尾 `user` 块；`sideband` 永不携带 Layer 7 通知。
  - `<tool_changes>` 仅通知名称或工具组级别的增减（不含描述/参数 Schema，仅在 `search_tools` 挂载时附加按需发现引导，UTF-8 `<= 2048` 字节按条目边界截断），观测基准随 `purpose: 'turn'` 请求持久保存并仅在 `turn` 结果持久提交时 ACK，免疫冷开/`rewind`/`fork` 失步。
  - `CallRecord` 在 `BatchAdmit` 持久化 `toolFingerprint`；单一原子复核函数把守 `evaluateToolApproval` 前、普通派发线性化点及崩溃恢复 HITL 批准线性化点三处（拦截返回 `not-executed` + `tool-disabled` 或 `tool-changed`）；活跃后台任务存在时保持挂载 `background_task`；`updateSurface` 返回 `retired` 排空 Promise；`WatchStream` 新增按对话发出的第 14 类瞬态事件 `tools_changed`。
- **6. `sideband` 可配置双模式（`'inherit'` vs `'disabled'`）**：
  - `SidebandSpec`、`ProbeOptions`、`SettleProbeOptions` 与压缩配置新增可选 `toolsMode: 'inherit' | 'disabled'`（默认 `'inherit'`，`conversation_ask` 默认 `'inherit'`）：
    - `'inherit'`：单次采样不执行工具，透传主会话经三层覆盖栈解析后的完整有效 `tools` 数组并设 `tool_choice: 'none'`（Surface 未变时 100% 复用 KV Cache）；
    - `'disabled'`：单次采样不执行工具，彻底省略 `tools` 与 `tool_choice` 字段（预算不计入工具 Schema），且当闭合历史含 `tool_use`/`tool_result` 时将其确定性折叠为纯文本块以防 Anthropic/OpenAI 返回 HTTP 400。
- **不做的内容（Explicit Non-Goals）**：
  - SDK 不解析/监听/写回任何宿主配置文件（如 `config.toml`、`mcp.json`）；
  - SDK 不在内核引入 HTTP/SSE/OAuth MCP 传输依赖；
  - `sideband` 保持严格单次隔离采样、不执行工具循环；
  - `0.x` 阶段不提供 v0.7 旧格式（`schemaVersion = 4`）的读兼容层。
- **破坏性变更与升级说明（`0.x.x` 阶段）**：
  - `SESSION_SCHEMA_VERSION` 升至 **`5`**，实现指纹 descriptor 升至 **`version: 5`**（纳入 `profile.toolPool` 与核心工具元数据，排除动态 `toolGroups`）。
  - 打开 `schemaVersion < 5` 的旧会话（如 v0.7 遗留会话）MUST 以独立结构化错误 **`409 session-schema-unsupported`**（`details: { found, supported: 5 }`）明确拒绝，严禁误报 `503 corrupt-session`。
  - `ConversationRecord.birthTools` 替换为 `toolPool`（默认 `mode: 'locked'`）；`activeBinding.tools` 变为可选且 `Directive({ type: 'tools' })` 支持 `null` 重置；错误码 `tool-outside-birth-scope` 替换为 `tool-outside-pool`；系统保留名新增 `tool_changes_notice`；`FrozenRequest.taskBoardNotice` 升级为统一 `layer7Notices`。
  - 三语言包同步升版至 **`0.8.0`**；受影响的 6 份共同 schema 独立升版：`conversation-runtime@0.4.0`、`session-configuration@0.5.0`、`tool-conversations@0.7.0`、`conversation-delegation@0.6.0`、`sideband-and-collaboration@0.2.0`、`session-service@0.8.0`。

## Impact

- Affected root specs:
  - `openspec/specs/conversation-runtime/spec.md`（`0.3.0 -> 0.4.0`）
  - `openspec/specs/session-configuration/spec.md`（`0.4.0 -> 0.5.0`）
  - `openspec/specs/tool-conversations/spec.md`（`0.6.0 -> 0.7.0`）
  - `openspec/specs/conversation-delegation/spec.md`（`0.5.0 -> 0.6.0`）
  - `openspec/specs/sideband-and-collaboration/spec.md`（`0.1.0 -> 0.2.0`）
  - `openspec/specs/session-service/spec.md`（`0.7.0 -> 0.8.0`）
- Affected language implementations & specs: `typescript/`、`python/`、`rust/`（同步升版 `0.8.0`）
- Affected docs & examples: 根 `README.md`、`CHANGELOG.md`、`docs/manual/`、`docs/design/`、`docs/release.md`、`docs/implementation-matrix.md`、`examples/macro-observatory`
