# 09 · 错误码权威目录、三语言 API 对照与宿主架构范式

本章节汇总 `v1.0.0`（GA 稳定主版本 · Schema v7 + 冻结公开 API）跨语言统一错误码矩阵、三语言公开入口对照表，以及五套可直接落地的生产宿主架构装配范式。

---

## 1. `ServiceError` 权威错误码目录（三语言统一 HTTP 状态矩阵）

所有服务错误均携带稳定机器可读 `code`、HTTP 中立状态提示 `status` 以及可选脱敏 JSON `details`（绝不泄露底层密钥、进程启动参数或原始宿主路径）：

### 1.1 存储、锁、Schema 与生命周期错误

| `code` | `status` | 典型 `details` | 触发条件与处理建议 |
|---|---|---|---|
| `invalid-server-config` | `400` | `{ field, reason?, unknownFields? }` | `dataDir`、`storage`、`bindingFallback` 非法，或传入已移除的装配选项 |
| `volume-already-open` | `409` | `{ constraint: 'storage-owner' }` | `lockScope: 'volume'` 下另一进程或同进程已持有该 `dataDir` 排他锁 |
| `session-already-open` | `409` | `{ constraint: 'storage-owner', sessionId }` | `lockScope: 'session'` 下另一进程已持有目标会话锁，或在大小写不敏感 FS 上以大小写别名访问已打开会话 |
| `storage-layout-mismatch` | `409` | `{ constraint: 'storage-layout', expectedLayout, detectedLayout }` | 启动期探测到 `sessionsRoot` 已存在另一布局的持久化会话；切换配置或迁移后重试 |
| `session-schema-unsupported` | `409` | `{ found, supported: 7 }` | `openSession`/`recover`/`forkSession`/`inspectSession`/未打开 `deleteSession` 首行零副作用预检发现非 v7 历史（如旧 Schema v6）或未来版本卷；绝不误报 `503 corrupt-session` |
| `session-not-found` | `404` | `{ sessionId }` | 会话不存在，或在大小写不敏感 FS 上冷读取权威 `session:meta.sessionId` 与请求不符 |
| `session-already-exists` | `409` | `{ sessionId }` | `createSession` 或 `forkSession` 目标 `sessionId` 已存在 |
| `session-busy` | `409` | `{ sessionId }` | 对活跃、存在关闭屏障或未打开的崩溃残留非静止会话调用 `deleteSession` / `rebind` / 头部 `forkSession` |
| `cannot-close-root` | `409` | `{ conversationId }` | 尝试对根对话（`session:meta.rootConversationId`）调用 `conversations.terminate()` / `conv.terminate()`（释放实例请用 `session.close()`，物理删卷请用 `server.deleteSession()`） |
| `implementation-incompatible` | `409` | `{ expectedHash?, actualHash? }` | 部署实现指纹漂移、`rewind()` 目标分支重引入失配或严格/拒收回落模式下的绑定漂移；允许只读查询与 `cancel`，静止后调 `session.rebind()` 升级 |
| `record-too-large` | `413` | — | 单批 `Journal` 编码超出 `MAX_RECORD_BYTES`（1 MiB） |
| `storage-failed` / `corrupt-session` | `503` | — | 底层 I/O / `fsync` 故障，或日志完整区域篡改、`rewind` 头缺失、非法内层 `usage` `null` 等损坏（严禁覆写原文件） |
| `server-closed` / `session-closed` | `503` | — | 服务（含 TS `server.profiles()`）或会话/检视句柄已关闭 |

### 1.2 热更新、配置、执行、调度、指令、协作、HITL 与观察错误

| `code` | `status` | 典型 `details` / 触发场景 |
|---|---|---|
| `invalid-input` / `invalid-arguments` / `invalid-directive` / `conflicting-behaviors` / `invalid-override` / `invalid-limits` / `invalid-proxy` / `invalid-request-id` | `400` | 非法入参（含 TS 传入已移除的 `DirectiveOptions` 旧键）、工具参数违背 Schema、同条指令重复槽（`conflicting-behaviors`）、`updateLimits` 含未知/非标量键（如 `modelRetry`）、非法代理配置、`SidebandCommit.recordEvent` 传入瞬态名或伪造 `createdAt`，或 `rewind`/`directive` 非法 `operationId`/`requestId` |
| `invalid-output` / `invalid-sampling` / `invalid-fallback-binding` | `400` | `sideband` 结构化输出不满足 `outputSchema`；显式 `maxOutputTokens` 超出模型上限（`{ maxOutputTokens, limit }`）；自定义 `bindingFallback` 回调返回非法绑定或抛出异常 |
| `context-overflow` | `400` | 三语言发前窗口预算门卫检测到输入超出模型有效窗口（同时也是上游模型溢出失败码） |
| `modality-not-supported` / `invalid-image` | `400` | 向纯文本模型发图，或图片魔数/尺寸/`> 20 MiB` 非法 |
| `model-not-allowed` / `effort-not-allowed` / `tool-not-registered` | `400` | 越出 `Profile.models.allowed`（`{ model, allowedModels }`）、不支持的推理档位（`{ effort, model, supportedEfforts }`），或 `Profile.tools`/`deferredTools`/`serialTools` 引用未注册/非核心组工具 |
| `reserved-tool-name` / `invalid-tool` / `invalid-profile` | `400` | 注册触发 `isReservedToolName`（32 保留名 + `conversation_*` 前缀）、`toolGroups` 组内 `kind` 混杂、非法 `toolPool.groups`、非法 `limits.modelRetry` 或 Python 同键双别名混传（如 `maxOpenChildren` + `max_open_children`） |
| `invalid-skill` / `invalid-skill-id` / `skill-not-registered` / `skill-not-allowed` / `invalid-spawn-resolution` | `400` | 非法技能定义或 `SKILL_ID`、引用未注册/越权技能，或 `resolveSpawn` 返回非法结构（含显式 `model: null`） |
| `invalid-instruction-preset` / `invalid-settle-preset` / `self-target-forbidden` | `400` | 引用未注册指令/结算预设；跨对话工具（`conversation_send`/`conversation_ask`/`conversation_delegate`）自指（`{ conversationId }`） |
| `tool-outside-pool` / `profile-not-allowed` / `not-descendant` / `board-access-denied` / `approval-denied` | `403` | `Directive('tools')` 越出 `toolPool`、委派目标 Profile 不在 `allowedProfiles`、对非后代调用 `cancel`/`terminate`/`configure`、越权读黑板或审批被拒 |
| `safe-point-not-found` / `rewind-point-not-found` / `branch-not-found` / `conversation-not-found` / `interaction-not-found` / `artifact-not-found` / `skill-not-found` / `profile-not-found` / `background-task-not-found` | `404` | 目标安全点、时间线分支、对话、交互单、同树附件、允许集外技能、缺失 Profile 或未知后台任务不可达 |
| `tool-name-conflict` / `surface-in-use` / `model-in-use` / `effort-in-use` / `skill-loader-managed` / `reentrant-surface-update` | `409` | 跨组重名、`updateSurface` 删除活跃分支/`pendingSpawn` 在用 Profile/预设/模型、严格/拒收模式或在途 `pendingSpawn` 收窄在用 `effort`（`{ sessionId, conversationId, profileId, model, effort, supportedEfforts }`）、绑定 `skillLoader` 后直接调 `updateSurface({ skills })` 或回调内重入热更新 |
| `conversation-closed` / `target-closed` / `target-paused` / `not-paused` / `sideband-sealed` | `409` | 对已终结/关闭屏障对话执行写操作或 `resume`/`configure`/`InteractionChannel.resolve`；向已关闭目标发信/委派/配置（`{ conversationId, retention, canAsk: true, closedAt? }`）；`conversation_delegate` 目标处于暂停态（`{ conversationId, pauseReason }`）；`resume(id?)` 目标非暂停且无可排空队列（`{ conversationId, lifecycle }`）；调用已密封 `SidebandCommit` |
| `max-open-children` / `max-depth-exceeded` / `invalid-reparent` / `reparent-cycle` / `deadlock-detected` | `409` | 父对话开放子槽位已满（全路径含 `reparent` 携带 `{ parentId, limit }`）；委派/重挂载深度越界；非法重挂载根/关闭节点；`reparent` 成环；`conversation_observe(wait=true)` / `conversation_delegate` / `conversation_ask` 等待依赖成环 |
| `rewind-busy` / `request-id-conflict` / `stale-branch` / `interaction-already-settled` / `nothing-to-cancel` | `409` | 非静止 `rewind`、幂等键同 ID 异参冲突（含 `rewind` 的 `pointId`/`expectedHead`）、过期分支头、交互单已结或无活跃工作可取消 |
| `turn-duration-exceeded` / `tool-timeout` / `ask-user-timed-out` / `approval-timed-out` | `408` | 单轮时间、单工具看门狗或 HITL 超时 |
| `session-token-quota-reached` / `queue-full` / `turn-step-limit` / `turn-model-limit` / `turn-tool-limit` / `background-capacity` | `429` | `paused(quota_paused)` 未提额调用 `resume`/`resumeAll`/唤醒性 `directive`（`{ limit, actual }`），或排队输入、单轮软预算、后台任务容量达上限 |
| `cancelled` | `499` | 操作被取消（三语言统一 HTTP `499`） |
| `slow-observer` / `artifact-unavailable` / `loader-closed` / `usage-overflow` | `503` | `WatchStream` 超有效缓冲上限（默认 `128` 条 / `1 MiB`，可配置）结流；自有产物缺失/符号链接/SHA-256 篡改；对已关闭 `SkillLoader` 调 `reload()`；用量安全整数求和超过 `2^53 - 1` |
| `tool-disabled` / `tool-changed`（工具 `isError: true` 回执码） | — | 3 点执行前复检拦截中途禁用/热删（`tool-disabled`）或 Schema 指纹漂移（`tool-changed`），零宿主调用并反馈模型 |

---

## 2. `ModelError` 公开重试分类表与封闭诊断白名单

`retryable` 仅表示“以同一冻结请求再发一次是否可能得到不同结果”，并作为 `Profile.limits.modelRetry` 步内退避重试的封闭资格依据（绝不表示远端工具副作用可重做；仅在公开 `turns()` 读时按单表派生，非模型失败不写 `retryable`）：

| `retryable` | `ModelError.code` 完整清单（15 码） |
|---|---|
| **`true`（可重试）** | `transport`（封闭 7 枚举 `TRANSPORT_SOURCES`）、`rate-limit`、`incomplete-stream`、`stream-idle-timeout`（`{ limit, elapsedMs }`） |
| **`false`（不可重试）** | `context-overflow`、`context-budget`、`model-auth`、`invalid-request`、`invalid-stream`（互斥双分支白名单：2xx 非 SSE `{ status, code? }` 或封闭 16 枚举 `INVALID_STREAM_REASONS` `{ reason }`）、`invalid-usage`、`unsupported-finish-reason`、`protocol-closed`、`model-error`、`model-output-too-large`、`model-stream-too-large` |

---

## 3. 三语言公开 API 对照速查表（Pre-1.0 冻结）

| 能力 | TypeScript (`solaris-agent`) | Python (`solaris_agent`) | Rust (`solaris_agent`) |
|---|---|---|---|
| 创建与关闭服务 | `await createAgentServer(opts)` / `server.close()` | `await create_agent_server(...)` / `server.close()` | `create_agent_server(opts)?` / `server.close()` / `server.is_closed()` |
| 实时默认与目录投影 | `server.modelDefaults()` / `server.profiles()` / `server.listTools(filter)` / `server.listSkills(filter)` | `server.model_defaults()` / `server.profiles` / `server.providers` / `server.list_tools(...)` / `server.list_skills(...)` | `server.model_defaults()` / `server.profiles()` / `server.list_tools(filter)` / `server.list_skills(prefix)` |
| 绑定回落与常量导出 | `bindingFallback` / `REASONING_EFFORTS` / `PERSISTENT_RUNTIME_EVENT_KINDS` / `TRANSIENT_RUNTIME_EVENT_KINDS` / `RUNTIME_EVENT_KINDS` | `binding_fallback` / `REASONING_EFFORTS` / `PERSISTENT_RUNTIME_EVENT_KINDS` / `TRANSIENT_RUNTIME_EVENT_KINDS` / `RUNTIME_EVENT_KINDS` | `BindingFallbackPolicy` / `REASONING_EFFORTS` / `PERSISTENT_RUNTIME_EVENT_KINDS` / `TRANSIENT_RUNTIME_EVENT_KINDS` / `RUNTIME_EVENT_KINDS` |
| 存储配置 | `storage: { lockScope, lockFile, layout, sessionsDir, journalFile }` | `StorageOptions(lock_scope=..., lock_file=..., ...)` | `StorageOptions::new().with_lock_scope(...).with_layout(...)` |
| 声明画像/工具/MCP | `defineProfile` / `defineTool` / `defineMcpTools` | `define_profile` / `define_tool` / `define_mcp_tools` | `define_profile` / `define_tool` / `define_mcp_tools` |
| 统一内存技能加载 | `createSkillLoader(opts)` / `discoverSkills` | `SkillLoader` / `create_skill_loader` / `discover_skills` | `SkillLoader::new(opts)` / `discover_skills` |
| 热更新与覆盖栈 | `server.updateSurface(patch)` / `session.setOverrides(patch)` / `session.listTools(cid?, filter?)` | `server.update_surface(...)` / `session.set_overrides(...)` / `session.list_tools(...)` | `server.update_surface(patch)` / `session.set_overrides(patch)` / `session.list_tools(cid?, filter?)` |
| 协议、代理与估算 | `defaultProtocol` / `createDefaultProtocol({ proxy })` / `estimateInputTokens` / `resolveEffectiveProvider` | `DefaultProtocol(proxy=...)` / `ProxyConfig` / `resolve_effective_provider` | `DefaultProtocol::new()` / `with_proxy(ProxyConfig)` / `CustomProxyConfig` |
| 会话管理与无锁只读 | `createSession` / `openSession` / `forkSession` / `deleteSession` / `listSessions` / `listSessionSummaries` / `inspectSession` | `create_session` / `open_session` / `fork_session` / `delete_session` / `list_sessions` / `list_session_summaries` / `inspect_session` | `create_session` / `open_session` / `fork_session` / `delete_session` / `list_sessions` / `list_session_summaries` / `inspect_session` |
| 四动词生命周期 | `server/session.close()` · `conv.cancel()` · `conversations.terminate(id)` / `conv.terminate()` · `server.deleteSession(id)` | `server/session.close()` · `conv.cancel()` · `conversations.terminate(id)` / `conv.terminate()` · `server.delete_session(id)` | `server/session.close()` · `conv.cancel(...)` · `conversations().terminate(id)` / `conv.terminate()` · `server.delete_session(id)` |
| 统一 5 动词句柄 | `conv.submit` / `steer` / `interrupt` / `directive` / `cancel` | `conv.submit` / `steer` / `interrupt` / `directive` / `cancel` | `conv.submit` / `submit_parts` / `steer` / `steer_message` / `interrupt` / `directive` / `cancel` |
| 非唤醒配置修改 | `conversations.configure(id, patch)` / `conv.configure(patch)` | `conversations.configure(id, patch)` / `conv.configure(patch)` | `conversations().configure(id, ConversationConfigurePatch)` / `conv.configure(patch)`（`EffortOverride::Unspecified\|Clear\|Set`、`MaxOutputTokensOverride::Unspecified\|Clear\|Set`） |
| 恢复与停稳等待 | `session.resume(id?)` / `conv.resume()` / `session.resumeAll()` / `session.whenIdle()` / `conv.whenIdle()` | `session.resume(id?)` / `conv.resume()` / `session.resume_all()` / `session.when_idle()` / `conv.when_idle()` | `session.resume(id?)` / `conv.resume()` / `session.resume_all()` / `session.when_idle(t)` / `conv.when_idle(t)` |
| 收件箱投递 | `session.postToInbox(opts)` / `conv.postToInbox(opts)` | `session.post_to_inbox(...)` / `conv.post_to_inbox(...)` | `session.post_to_inbox(PostToInboxOptions)` / `conv.post_to_inbox(opts)` |
| 旁路与探针 | `conv.sideband(spec)`（`SidebandCommit.recordEvent`） / `conv.probe(opts)` | `conv.sideband(...)`（`commit.record_event`） / `conv.probe(...)` | `conv.sideband(SidebandOptions)`（`commit.record_event`） / `conv.probe_with(ProbeOptions)` |
| 压缩、预算与用量 | `conv.compact(opts)` / `conv.context()` / `conv.contextBudget()` / `session.usage(query)` | `conv.compact(...)` / `conv.context()` / `conv.context_budget()` / `session.usage(...)` | `conv.compact(opts)` / `conv.context()` / `conv.context_budget()` / `session.usage_query(UsageQuery)` |
| 轨迹与产物闭环 | `branches` / `turns` / `messagesPage` / `messageSummaries` / `toolFacts` / `toolFactsByRefs` / `artifactSource` / `readArtifact` | `branches` / `turns` / `messages_page` / `message_summaries` / `tool_facts` / `tool_facts_by_refs` / `artifact_source` / `read_artifact` | `branches` / `turns_in_branch` / `messages_page` / `message_summaries` / `tool_facts_with_options` / `tool_facts_by_refs` / `artifact_source` / `read_artifact` |
| 黑板、观察与恢复 | `session.taskBoard()` / `session.watch()` / `session.interactions` / `recover()` / `rebind()` / `listSafePoints()` / `rewind()` | `session.task_board()` / `session.watch()` / `session.interactions` / `recover()` / `rebind()` / `list_safe_points()` / `rewind()` | `session.task_board()` / `session.watch()` / `session.interactions` / `recover()` / `rebind()` / `list_safe_points()` / `rewind()` |

---

## 4. 五套典型宿主架构装配范式

### 范式一：云端多租户长驻 HTTP/SSE 服务（参考 [examples/macro-observatory](../../examples/macro-observatory/README.md)）
- **存储配置**：保持默认 `lockScope: 'volume'` + `.lock` + `'per-session-dir'`；多副本时由接入网关按 `sessionId` 做一致性路由，确保同卷仅由同一种语言 SDK 访问。
- **鉴权、回落与隔离**：网关完成 Bearer/JWT 鉴权后，将 `{ tenantId, userId, scope }` 写入 `createSession({ metadata })`，在工具 `execute`/`approvalPolicy` 中读取 `ctx.conversationMetadata` 执行租户行级鉴权；使用默认 `bindingFallback: 'fallback'`（或自定义降档回调）与 `server.modelDefaults()` 实现上游模型平滑退役零中断。
- **启动与退役**：服务启动枚举 `listSessionSummaries()`（容错处理非 v7 归档卷）→ 对活跃会话 `openSession()` + `recover()` / `rebind()`；退役单个非根子对话调 `conversations.terminate(id)`，退役整会话先 `cancel()` + `whenIdle()` + `session.close()`，再调 `server.deleteSession(id)` 物理删卷；对外通过 `session.watch()` 桥接 SSE，遇 `503 slow-observer` 触发客户端重拉快照。

### 范式二：无守护进程的多终端本地 CLI
- **存储配置**：`storage: { lockScope: 'session', lockFile: '.app.lock', layout: 'per-session-dir', sessionsDir: '', journalFile: 'events.jsonl' }`，多个终端窗口共享同一 `$APP_HOME/sessions/` 零锁冲突并发操作各自会话；同会话误双开立即捕获 `409 session-already-open`。
- **无打断切模型与实时 UI**：用户执行 `/model` 或 `/effort` 命令时调用 `conv.configure({ model, effort })`（依据 `applied: 'immediate' | 'queued'` 向 UI 精准反馈是否立即生效，不打断运行中工具也不误唤醒暂停态）；订阅 `session.watch()` 的 `conversation_binding`、`task_board`、`tool_progress` 与 `delta` 事件渲染动态状态行。
- **`/rewind` 与 `/fork`**：空闲回退直接调 `session.rewind({ pointId })`；跨终端从活跃会话历史安全点分叉直接调 `server.forkSession(sourceSid, { pointId, newSessionId })`（零写锁、零手动复制）。

### 范式三：宿主自定义 Goal / 自动评审收敛循环
- **声明配置**：在 `Profile.completion`（任意模式 `open | strict | collaborative`）配置 `settlePresets`（如 `'goal'`、`'review-gate'`）与 `maxSettleBounces`；开启 `taskBoard: { requireCleanOnSettle: true }` 防止模型遗留未收尾子任务。
- **裁决实现**：在 `onBeforeSettle(ctx)` 中组合确定性检查（测试退出码、Schema 规则、工作树洁净度）与零污染 `ctx.probe()` 裁判；未达标返 `{ action: 'continue', feedback }` 写入原生 `role: 'event'` `completion_settle_feedback` 留在本轮续跑，需人工裁决返 `{ action: 'pause', reason }` 停驻 `Paused(host_pause)`。
- **动态开关与批量恢复**：用户切换模式时通过 `conv.directive('followUp', [{ type: 'settlePolicy', preset: 'goal' | null }, ...])` 动态开关；仅恢复前台调用 `session.resume()`，恢复整会话全部暂停专家调用原子 `session.resumeAll()`。

### 范式四：多智能体隔离工作树协作、正式委派与外部收件箱驱动
- **隔离派生与动态技能注入**：通过 `createSkillLoader({ roots, watch })` 挂载标准 `agentskills.io` 技能目录；在 `createAgentServer({ resolveSpawn })` 中读取 `ctx.parentModel`/`ctx.parentEffort` 为每次 `conversation_spawn` 分配独立 Git worktree / 沙盒路径并注入 `metadata`/`model`/`effort`/`skills`（或开启 `Profile.delegation.inheritSkills: 'intersect'`）。
- **监督树与委派解耦**：根对话 `Profile` 配置 `delegation: { allowedProfiles: ['worker'], maxDepth: 2, maxOpenChildren: 4, allowCommunication: true, allowConfigure: true }`。需要结果回传的任务使用 `conversation_delegate`（`1 delegation = 1 dedicated Turn`，进入 `CompletionGate` Step ② 并自动享受 `WUNTRACED`/`SIGTTIN`/QNX 隔离，任务结束后经 `delegation_settled` 精确交付原发起轮）；纯异步提示用 `conversation_send`；工作树任务全部收尾后由父对话调用 `conversation_terminate` 释放 `maxOpenChildren` 名额（历史仍可 `conversation_ask` 只读咨询）。
- **外部系统接入**：CI、定时巡检或监控 Webhook 通过 `session.postToInbox({ source, content, data, coalesceKey, wake: 'always' })` 以原生 `role: 'event'`（`conversation_inbox_delivery`）安全投递至目标对话，绝不伪造用户消息，且严格保护 `paused` 与在途 `ask_user`。

### 范式五：异步后台 MCP 热加载 + 会话/全局两级禁用（动态工具池模式）
- **瞬间启动与双池隔离**：主交互 Profile 显式开启 `toolPool: { mode: 'dynamic', groups: ['mcp:*'], dynamicDelivery: 'deferred', discovery: 'auto' }`，受限审计/沙盒子 Profile 保持默认 `mode: 'locked'`。`createAgentServer` 仅装配核心本机工具，毫秒级冷启动。
- **后台并发热注入与断线重连**：每个 MCP 服务独立异步建连后调用 `server.updateSurface({ toolGroups: { ['mcp:' + name]: { kind: 'mcp', delivery: 'deferred', enabled: true, tools } } })` 并发注入（仅扫描活跃分支，冻结分支零阻断）；模型通过 Layer 7 原生 `tool_changes_notice` 获悉新组并按需 `search_tools` 发现；断线重连以同 Schema 闭包调用 `updateSurface` 静默换连，等待 `await res.retired` 后关闭旧连接。
- **两级禁用与零直读观测**：仅当前会话禁用调用 `session.setOverrides({ scope: 'memory' | 'session', toolGroups: { 'mcp:github': { enabled: false } } })`；全局禁用落盘后调 `server.updateSurface(...)`。UI 枚举调用 `session.listTools(undefined, { kind: 'mcp' })`、成本核算调用三语言齐平的 `session.usage(query)`，导出多分支轨迹与多媒体附件直接通过 `SessionInspector` 闭环完成。
