# `server/` — 进程内服务宿主、不可变 HostSurface 与跨会话管理

`server/` 是应用接入 SDK 的顶层入口（`createAgentServer`）：在进程内装配不可变版本化资源目录 `HostSurfaceSnapshot`（`providers`、`profiles`、核心 `registeredTools`、`mcpSources`、动态 `toolGroups` 与 `workspaceInstructions`），获取排他锁，维护已打开会话的内存注册表，并提供会话生命周期管理、只读注册工具枚举 `listTools(filter?)` 与单一原子热更新 `updateSurface(patch)`。

## 架构位置与职责边界

本模块处于最外层宿主边界，连接 [definitions/](../definitions/README.md)、[storage/](../storage/README.md) 与 [session/](../session/README.md)：

- **零业务 IAM 耦合**：移除全部 `authorize` / `Principal` 回调与主体过滤；`createSession`、`openSession`、`listSessions` 与 `deleteSession` 直接按 `sessionId` 和 `profileId` 运行。
- **声明式存储布局与双粒度排他锁保护**：支持通过 `storage` 配置中性锁名（默认 `.lock`）、目录布局（默认内聚 `'per-session-dir'`，可选 `'flat'`）、`sessionsDir`（支持 `''`）与 `journalFile`；默认 `lockScope: 'volume'` 持有 `dataDir` 独占锁至 `close()`，可选 `lockScope: 'session'` 按打开会话持锁以支持同 `dataDir` 下无 daemon 多进程并发操作不同会话。
- **核心/动态严格分区与版本化热更新**：`registeredTools` 与装配期 `mcpSources` 固定归属保留组 `'default'` 并纳入核心实现指纹（`version: 5`）；动态 `toolGroups` 独立按组键热增删改且不破坏冷重启兼容性；`updateSurface(patch)` 按唯一锁序 `updateMutex -> 全已打开会话 commitMutex(sessionId 升序) -> 快照原子切换` 执行，配合 `AsyncLocalStorage` 任务级重入守卫（`409 reentrant-surface-update`）与 `ToolRetirementTracker` 排空 Promise。

## 核心能力

1. **不可变版本化宿主表面与重入/排空控制（`surface.ts`）**：定义 `HostSurfaceSnapshot`、`ToolGroupUpdate`、`ToolGroupSnapshot`、`UpdateSurfacePatch`、`UpdateSurfaceResult`、`ListToolsFilter`、`ServerToolView`、`SessionToolView`、`CommitMutex`（含 `AsyncLocalStorage` 重入检测与 `runDetachedFromCommitLock`）及 `ToolRetirementTracker`（跟踪在途与已批准待派发工具租约生成 `retired` Promise）；提供 `buildHostSurfaceSnapshot`（核心/动态分区、保留名 `400 reserved-tool-name`、同/跨组 `409 tool-name-conflict`、组 `kind` 自动推导与 `Profile.tools`/`deferredTools`/`serialTools` 仅引用核心工具校验）、`diffHostSurfaceSnapshots`（解耦纯声明规范等价与函数引用 `===` 闭包刷新）及 `listServerTools`（`owner: 'system'` 返回 `[]`）。
2. **按会话可达集的实现指纹（`implementation.ts`）**：`sessionImplementationDescriptor`（`version: 5`）与 `implementationHash` 仅汇总从根 Profile 出发通过 `delegation.allowedProfiles` 可达的 Profile（含 `toolPool`）、引用的 Provider/Model 及核心静态工具（含 `kind`/`group`/`delivery`、`parameters`、`usagePrompt`、`idempotent`、`approvalPolicy`、`background`），严格排除动态 `toolGroups`，并在引用已删除 Profile 时记录 `missingProfiles` 以确保冷开保持 `compatible: false`。
3. **会话生命周期、Schema v5 门禁、安全点分叉与单一原子热更新（`agentServer.ts`）**：
   - `createSession` / `openSession` / `forkSession` / `deleteSession`：全部冷加载路径均在构造 `new Journal(...)` 之前先通过零副作用首行预检 `verifyFirstLineSessionMeta`（校验 `sessionId` 一致性与 `schemaVersion === 5`，不符一律返回 `409 session-schema-unsupported` 且零触碰 `index/manifest.json`、不截断尾行、不把未来 v6 扩展记录误报为 `503 corrupt-session`），加载后再执行 `assertSupportedSessionSchema` 纵深防御；支持 `SurfaceReadWriteGate` 与 `updateSurface` 协同防并发打开读到陈旧快照。
   - `updateSurface(patch)`：支持原子更新 `providers`（含 `baseUrl`、`endpoint.headers`/`query` 与 `outputLimitField` 独立规范比较）、`profiles`、`defaultProfileId`、`registeredTools`（保留装配期 `mcpSources`）、局部 `toolGroups` upsert/`null` 删除、`workspaceInstructions` 与 `refreshOpenSessionSkills`；仅拒绝本次更新引入的引用移除/收窄（`409 surface-in-use` / `409 model-in-use`，冷打开的不兼容旧会话不会阻塞无关热更新）、两阶段原子技能刷新（Phase 1 严格扫描写 `.skills-<ref>.tmp` + `fsync`，失败中止不换快照；Phase 2 原子 `rename` + 内存切换）、拿全锁后再次过滤并发关闭会话、仅对原本已 `compatible === true` 的打开会话同步推进 `BINDING_KEY`（绝不洗白冷开漂移会话），并在声明实质变化时按对话推送 `tools_changed` 事件。
   - `listSessions()` / `profiles()` / `listTools(filter?)` / `close()`（排空在途 `updateSurface`、`deleteSession` 与已打开会话后关闭 MCP 与锁）。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [agentServer.ts](agentServer.ts) | 定义 `AgentServer`、`AgentServerOptions`（含 `storage`、`toolGroups` 与 `resolveSpawnMetadata`）、`CreateSessionOptions`、`ForkSessionOptions`，实现 `createAgentServer`、`updateSurface`、`listTools`、Schema v5 门禁、双粒度排他锁、跨会话 `forkSession` 与生命周期管理 |
| [surface.ts](surface.ts) | 定义不可变 `HostSurfaceSnapshot`、`CommitMutex`（含 `AsyncLocalStorage` 重入守卫）、`ToolRetirementTracker`，实现表面构造校验、规范/闭包双层差异比较与 `listServerTools` |
| [implementation.ts](implementation.ts) | 实现 `version: 5` 的 `sessionImplementationDescriptor`、`implementationDescriptor` 与 `implementationHash`，仅覆盖可达核心 Profile 与核心静态工具并排除动态 `toolGroups` |
