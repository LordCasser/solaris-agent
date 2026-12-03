# 09 · 错误码权威目录、三语言 API 对照与宿主架构范式

本章节汇总全部公开错误码分类、三语言命名与接口映射，并给出五套可直接照搬的端到端生产宿主架构装配范式。

---

## 1. `ServiceError` 核心错误码目录

所有服务错误均携带稳定机器可读 `code`、HTTP 中立状态提示 `status` 以及可选脱敏 JSON `details`（绝不泄露底层密钥、进程启动参数或原始宿主路径）：

### 1.1 存储、锁与生命周期错误

| `code` | `status` | 典型 `details` | 触发条件与处理建议 |
|---|---|---|---|
| `invalid-server-config` | `400` | `{ field, reason?, unknownFields? }` | `dataDir` 或 `storage` 非法（UTF-8 超长、路径穿越、保留名、`reserved-device-name`、`conflicts-with-sessions`、`journalFile-unsupported-in-flat-layout`） |
| `volume-already-open` | `409` | `{ constraint: 'storage-owner' }` | `lockScope: 'volume'` 下另一进程或同进程已持有该 `dataDir` 排他锁 |
| `session-already-open` | `409` | `{ constraint: 'storage-owner', sessionId }` | `lockScope: 'session'` 下另一进程已持有目标会话锁，或在大小写不敏感 FS 上以不同大小写别名访问已打开会话 |
| `storage-layout-mismatch` | `409` | `{ constraint: 'storage-layout', expectedLayout, detectedLayout }` | 启动期探测到 `sessionsRoot` 已存在另一布局的持久化会话；按升级规程切换配置或迁移后重试 |
| `session-schema-unsupported` | `409` | `{ found, supported: 6 }` | `openSession`/`recover`/`forkSession`/未打开 `deleteSession` 首行零副作用预检发现非 v6 历史/未来会话卷（如 v0.8.0 `schemaVersion = 5`）；绝不误报 `503 corrupt-session` |
| `session-not-found` | `404` | `{ sessionId }` | 会话不存在，或在大小写不敏感 FS 上冷读取权威 `session:meta.sessionId` 与请求不符 |
| `session-already-exists` | `409` | `{ sessionId }` | `createSession` 或 `forkSession` 目标 `sessionId` 已存在 |
| `session-busy` | `409` | `{ sessionId }` | 对活跃会话或未打开的崩溃残留非静止会话调用 `deleteSession` / 头部 `forkSession`；先 `open → recover → close` 再操作 |
| `implementation-incompatible` | `409` | `{ expectedHash?, actualHash? }` | 部署实现指纹漂移；允许只读查询与 `cancel`，静止后调用 `session.rebind()` 升级 |
| `record-too-large` | `413` | — | 单批 `Journal` 编码超出 `MAX_RECORD_BYTES`（1 MiB） |
| `storage-failed` / `corrupt-session` | `503` | — | 底层 I/O / `fsync` 故障或日志完整区域中间损坏（严禁覆写原文件） |
| `server-closed` / `session-closed` | `503` | — | 服务或会话已关闭 |

### 1.2 热更新、覆盖栈、执行、调度、指令、协作、HITL 与观察错误

| `code` | `status` | 触发场景 |
|---|---|---|
| `invalid-directive` / `conflicting-behaviors` / `invalid-override` / `invalid-limits` / `invalid-proxy` | `400` | 非法指令控制词、同条指令重复槽、`session.setOverrides` / `session.updateLimits`（含未知/非标量键或双别名）非法，或 `DefaultProtocol` 自定义代理 URL/`noProxy` 配置非法 |
| `modality-not-supported` / `invalid-image` | `400` | 向纯文本模型发图，或图片魔数/尺寸/`> 20 MiB` 非法 |
| `model-not-allowed` / `effort-not-allowed` / `tool-not-registered` | `400` | 越出 `Profile` 模型/档位白名单，或 `Profile.tools`/`deferredTools`/`serialTools` 引用未注册/非核心组工具 |
| `reserved-tool-name` / `invalid-tool` / `invalid-profile` | `400` | 注册占用 20 个保留工具名、`toolGroups` 组内 `kind` 混杂、非法 `toolPool.groups` 通配符或非法声明（如使用已移除的 `resolveSpawnMetadata`/`skillsDirectory`） |
| `invalid-skill` / `invalid-skill-id` / `skill-not-registered` / `skill-not-allowed` / `invalid-spawn-resolution` | `400` | 非法技能定义或 `SKILL_ID`、引用未注册技能、出生或指令传入不在 Profile 允许集内的技能，或 `resolveSpawn` 返回非法结构 |
| `invalid-instruction-preset` / `invalid-settle-preset` | `400` | 出生参数、指令或 `rebind` 引用了未在对应 `Profile` 定义的指令预设或结算预设 |
| `deadlock-detected` / `self-target-forbidden` / `conversation-cycle` | `400` | `conversation_observe`/`ask` 等待环、自问或非法 `reparent` 成环 |
| `tool-outside-pool` | `403` | `Directive({ type: 'tools', tools })` 请求的工具超出该对话 `toolPool` 边界（取代历史 `tool-outside-birth-scope`） |
| `not-descendant` / `board-access-denied` / `approval-denied` | `403` | 越权取消非后代、越出 `TaskBoard.visibility` 读取黑板、审批被拒 |
| `safe-point-not-found` / `rewind-point-not-found` / `branch-not-found` / `conversation-not-found` / `interaction-not-found` / `artifact-not-found` / `skill-not-found` / `profile-not-found` | `404` | 目标安全点、时间线分支、对话、交互单、同树附件、允许集外技能或缺失 Profile 不可达 |
| `tool-name-conflict` / `surface-in-use` / `model-in-use` / `skill-loader-managed` / `reentrant-surface-update` | `409` | 装配或 `updateSurface` 存在跨组重名、删除在用 Profile/预设/模型（全分支/`PendingDirective`）、在已绑定 `skillLoader` 时直接调 `updateSurface({ skills })`、或在持 `commitMutex` 回调内重入 `updateSurface` / `skillLoader.reload()` |
| `request-id-conflict` / `stale-branch` / `interaction-already-settled` / `sideband-commit-closed` / `target-closed` / `max-active-children` / `delegation-depth-exceeded` | `409` | 幂等键载荷冲突、过期分支头、交互单已结、旁路提交已封口、发往已关闭对话或拓扑容量/深度超限 |
| `turn-duration-exceeded` / `tool-timeout` / `ask-user-timed-out` / `approval-timed-out` | `408` | 单轮时间、单工具看门狗或 HITL 超时 |
| `queue-full` / `turn-step-limit` / `turn-model-limit` / `turn-tool-limit` / `background-capacity` | `429` | 排队输入、单轮软预算或后台任务容量达上限 |
| `slow-observer` / `artifact-unavailable` / `loader-closed` | `503` | `WatchStream` 超出 `128` 条 / `1 MiB` 上限（携带 `{ constraint: 'observation', lastCommitSeq }`）、自有 `<64-hex>`/`p1.` 产物文件缺失/符号链接/SHA-256 篡改，或对已关闭 `SkillLoader` 调用 `reload()` |
| `tool-disabled` / `tool-changed`（工具 `isError: true` 回执码） | — | 3 点执行前复检发现工具在中途已被禁用/删除（`tool-disabled`）或规范 Schema 指纹漂移（`tool-changed`），零宿主调用并反馈模型重试 |

---

## 2. `ModelError` 公开重试分类表（三语言统一 15 码读时派生）

`retryable` 仅表示“以同一冻结请求再发一次是否可能得到不同结果”，并作为 `Profile.limits.modelRetry` 步内退避重试的封闭资格依据（绝不表示远端工具副作用可重做；不落盘，仅在公开 `turns()` 读时按单表派生，非模型失败不写 `retryable`）：

| `retryable` | `ModelError.code` 完整清单 |
|---|---|
| **`true`（可重试）** | `transport`、`rate-limit`、`incomplete-stream`、`stream-idle-timeout` |
| **`false`（不可重试）** | `context-overflow`、`context-budget`、`model-auth`、`invalid-request`、`invalid-stream`、`invalid-usage`、`unsupported-finish-reason`、`protocol-closed`、`model-error`、`model-output-too-large`、`model-stream-too-large` |

---

## 3. 三语言公开 API 对照速查表

| 能力 | TypeScript (`solaris-agent`) | Python (`solaris_agent`) | Rust (`solaris_agent`) |
|---|---|---|---|
| 创建服务 | `await createAgentServer(opts)` | `await create_agent_server(...)` | `create_agent_server(opts)?` |
| 存储配置 | `storage: { lockScope, lockFile, layout, sessionsDir, journalFile }` | `StorageOptions(lock_scope=..., lock_file=..., ...)` | `StorageOptions::new().with_lock_scope(...).with_layout(...)` |
| 声明画像/工具/MCP | `defineProfile` / `defineTool` / `defineMcpTools` | `define_profile` / `define_tool` / `define_mcp_tools` | `define_profile` / `define_tool` / `define_mcp_tools` |
| 统一内存技能加载与监控 | `createSkillLoader(opts)` / `discoverSkills` / `server.listSkills` | `SkillLoader` / `create_skill_loader` / `discover_skills` / `server.list_skills` | `SkillLoader::new(opts)` / `discover_skills` / `server.list_skills` |
| 热更新与工具枚举 | `server.updateSurface(patch)` / `server.listTools(filter)` | `server.update_surface(...)` / `server.list_tools(...)` | `server.update_surface(patch)` / `server.list_tools(filter)` |
| 会话元数据与覆盖栈 | `session.updateMetadata(patch, opts)` / `session.setOverrides(patch)` / `session.listTools(filter)` | `session.update_metadata(patch, ...)` / `session.set_overrides(...)` / `session.list_tools(...)` | `session.update_metadata(patch, opts)` / `session.set_overrides(patch)` / `session.list_tools(filter)` |
| 协议与可选代理基元 | `defaultProtocol` / `createDefaultProtocol({ proxy })` / `resolveEffectiveProvider` | `DefaultProtocol(proxy=...)` / `ProxyConfig` / `resolve_effective_provider` | `DefaultProtocol::new()` / `from_env_proxy()` / `with_proxy(ProxyConfig)` / `CustomProxyConfig` |
| 会话管理与无锁只读 | `createSession` / `openSession` / `forkSession` / `deleteSession` / `listSessions` / `listSessionSummaries` / `inspectSession` | `create_session` / `open_session` / `fork_session` / `delete_session` / `list_sessions` / `list_session_summaries` / `inspect_session` | `create_session` / `open_session` / `fork_session` / `delete_session` / `list_sessions` / `list_session_summaries` / `inspect_session` |
| 只读轨迹与产物闭环 | `branches` / `turns` / `messagesPage` / `messageSummaries` / `toolFacts` / `toolFactsByRefs` / `readArtifact` | `branches` / `turns` / `messages_page` / `message_summaries` / `tool_facts` / `tool_facts_by_refs` / `read_artifact` | `branches` / `turns_in_branch` / `messages_page` / `message_summaries` / `tool_facts_in_branch` / `tool_facts_by_refs` / `read_artifact` |
| 指令控制 | `conv.directive` / `followUp` / `steer` / `interrupt` / `cancel` | `conv.directive` / `follow_up` / `steer` / `interrupt` / `cancel` | `conv.directive` / `submit` / `submit_parts` / `steer` / `interrupt` / `cancel` |
| 异步事件 | `session.postEvent(opts)` | `session.post_event(...)` | `session.post_event(opts)` |
| 旁路与探针 | `conv.sideband({ ..., toolsMode })` / `conv.probe({ ..., toolsMode })` | `conv.sideband(..., tools_mode=...)` / `conv.probe(..., tools_mode=...)` | `conv.sideband(opts)` / `conv.probe(opts)`（`SidebandToolsMode`） |
| 压缩与预算 | `conv.compact(opts)` / `conv.context()` / `conv.contextBudget()` | `conv.compact(...)` / `conv.context()` / `conv.context_budget()` | `conv.compact(opts)` / `conv.context()` / `conv.context_budget()` |
| 黑板与观察 | `session.taskBoard()` / `session.watch()` / `session.interactions` | `session.task_board()` / `session.watch()` / `session.interactions` | `session.task_board()` / `session.watch()` / `session.interactions` |
| 恢复/重绑/回退 | `session.recover()` / `rebind()` / `listSafePoints()` / `rewind()` | `session.recover()` / `rebind()` / `list_safe_points()` / `rewind()` | `session.recover()` / `rebind()` / `list_safe_points()` / `rewind()` |

---

## 4. 五套典型宿主架构装配范式

### 范式一：云端多租户长驻 HTTP/SSE 服务（参考 [examples/macro-observatory](../../examples/macro-observatory/README.md)）
- **存储配置**：保持默认 `lockScope: 'volume'` + `.lock` + `'per-session-dir'`；多副本时由接入网关按 `sessionId` 做一致性路由。
- **鉴权与隔离**：网关完成 Bearer/JWT 鉴权后，将 `{ tenantId, userId, scope }` 写入 `createSession({ metadata })`，并在工具 `execute`/`approvalPolicy` 中读取 `ctx.conversationMetadata` 执行租户行级鉴权。
- **启动与升级**：服务启动枚举 `listSessions()` → 对旧指纹会话先读取已完成输出归档，再 `recover()` / `rebind()` 或 `cancel({ closeConversation: true })` 退役；对外通过 `session.watch()` 桥接 SSE，遇 `503 slow-observer` 发送刷新信号触发客户端重拉快照。

### 范式二：无守护进程的多终端本地 CLI（Grow v3 模式）
- **存储配置**：`storage: { lockScope: 'session', lockFile: '.app.lock', layout: 'per-session-dir', sessionsDir: '', journalFile: 'events.jsonl' }`，多个终端窗口共享同一 `$APP_HOME/sessions/` 零锁冲突并发操作各自会话；同会话误双开立即捕获 `409 session-already-open` 提示用户。
- **实时 UI 状态行**：开启 `Profile.taskBoard: true`，订阅 `session.watch()` 的 `task_board`、`tool_progress` 与 `delta` 事件，直接把 `activeHeadline` 渲染为终端动态状态条（“正在执行：xxx”）。
- **`/rewind` 与 `/fork`**：空闲回退直接调 `session.rewind({ pointId })`；跨终端从正在跑的会话历史安全点分叉新窗口直接调 `server.forkSession(sourceSid, { pointId, newSessionId })`（零写锁、无须手工复制目录）。

### 范式三：宿主自定义 Goal / 自动评审收敛循环
- **声明配置**：在 `Profile.completion`（任意模式 `open | strict | collaborative`）配置 `settlePresets`（如 `'goal'`、`'review-gate'`）与 `maxSettleBounces`；开启 `taskBoard: { requireCleanOnSettle: true }` 防止模型遗留未收尾子任务。
- **裁决实现**：在 `onBeforeSettle(ctx)` 中组合确定性检查（测试退出码、Schema 规则、工作树洁净度）与零污染 `ctx.probe()` 裁判；未达标返 `{ action: 'continue', feedback }` 留在本轮内原位续跑，需人工裁决返 `{ action: 'pause', reason }` 停驻 `Paused(host_pause)`。
- **动态开关**：用户通过 CLI/UI 命令切换模式时，宿主仅需向对话发送一条 `{ type: 'settlePolicy', preset: 'goal' | null }` 的 `Directive`，运行期实时生效且冷重开持久化。

### 范式四：多智能体隔离工作树协作 + 领域技能继承与外部事件驱动
- **隔离派生与动态技能注入**：通过 `discoverSkills(roots)` 在启动期发现并筛选标准 `agentskills.io` 技能包注册至 `AgentServerOptions.skills`；在 `createAgentServer({ resolveSpawn })` 中为每次 `conversation_spawn` 分配独立 Git worktree / 沙盒路径并同时注入 `metadata`、`skills`（或开启 `Profile.delegation.inheritSkills: 'intersect'` 自动继承父对话领域技能）与 `instructionPreset`，无需复制“Profile × 领域”变体；在业务工具（`read_file`/`run_cmd`）内强制将操作路径限制在 `ctx.conversationMetadata.workspaceDir` 内。
- **树协作**：根对话 `Profile` 配置 `delegation: { allowedProfiles: ['worker'], maxDepth: 2, maxActiveChildren: 4, allowCommunication: true }`，模型并行 `conversation_spawn` 多个子工作树任务，通过 `conversation_observe(wait=true)` 零采样汇总进度与各子对话 `activeHeadline`。
- **外部系统接入**：CI、定时巡检或监控 Webhook 通过 `session.postEvent({ source, content, data, coalesceKey, wake: 'always' })` 以成对合成工具记录安全投递至目标对话，既不伪造用户消息，又不打断已暂停或正在等待人类回复的对话。

### 范式五：异步后台 MCP 热加载 + 会话/全局两级禁用（Grow 动态工具池模式）
- **瞬间启动与双池隔离**：主交互 Profile 显式开启 `toolPool: { mode: 'dynamic', groups: ['mcp:*'], dynamicDelivery: 'deferred', discovery: 'auto' }`，而受限审计/沙盒子 Profile 保持默认 `mode: 'locked'`（绝不受后台新加载 MCP 扩张）。`createAgentServer` 仅装配核心本机工具，毫秒级冷启动，绝不阻塞等待慢速 MCP 握手。
- **后台并发热注入与断线重连**：每个 MCP 服务独立起异步协程建连，就绪后调用 `server.updateSurface({ toolGroups: { ['mcp:' + name]: { kind: 'mcp', delivery: 'deferred', enabled: true, tools } } })` 并发注入（互不覆盖），模型在下一轮通过 Layer 7 极简 `<tool_changes>` 标签获悉新 MCP 组上线并按需调用 `search_tools` 发现具体工具（KV Cache 零污染）；MCP 断线重连时再次以同 Schema 闭包调用 `updateSurface` 静默换连，等待 `await res.retired` 后关闭旧进程。
- **两级禁用清晰分层**：
  - **仅在当前会话禁用（不落盘配置）**：调用 `session.setOverrides({ scope: 'memory', toolGroups: { 'mcp:github': { enabled: false } } })`（若希望随本会话重启/分叉保持，换用 `scope: 'session'`），3 点执行前复检立即拦截排队中调用为 `tool-disabled`；
  - **全局禁用（落盘宿主配置文件）**：宿主落盘 `config.json` 后调用 `server.updateSurface({ toolGroups: { 'mcp:github': { kind: 'mcp', enabled: false, tools } } })`（或传 `null` 卸载整组），磁盘 `skills/` 变动直接由绑定到 `AgentServerOptions.skillLoader` 的统一内存 `SkillLoader` 自动防抖热重载并推送第 15 类 `skills_changed` 事件（零 `.skill-blobs/` 与 `skills.json` 落盘）；
  - **UI 工具与轨迹只读表面**：调用 `session.listTools(undefined, { kind: 'mcp' })` 获取 6 态工具视图并监听 `tools_changed`/`skills_changed`；导出多分支轨迹与多媒体附件直接通过 `SessionInspector` 的 `branches()` / `turns()` / `messagesPage()` / `toolFacts()` / `readArtifact()` 零直读内部文件闭环。
