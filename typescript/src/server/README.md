# `server/` — 进程内服务宿主、非阻塞异步生命周期、无锁只读检视与单一原子热更新编排（L5）

`server/` 是应用接入 SDK 的顶层入口（`createAgentServer`）：在进程内装配并持有不可变版本化宿主表面 [HostSurfaceSnapshot](../surface/README.md)（含 `skills` 与 `resolveSpawn`），管理排他锁与已打开会话的内存注册表，提供非阻塞异步会话生命周期（`createSession`、`openSession`、`forkSession`、`deleteSession`、`listSessions`）、逐项容错摘要枚举（`listSessionSummaries`）、100% 无锁只读检视（`inspectSession`）、只读工具/技能枚举（`listTools`、`listSkills`）以及单一原子热更新编排 `updateSurface(patch)`。

## 架构位置与职责边界

本模块位于 **L5** 最外层宿主边界，向下编排 [definitions/](../definitions/README.md)、[storage/](../storage/README.md)（含 [storage/fork.ts](../storage/fork.ts)）、[surface/](../surface/README.md) 与 [session/](../session/README.md)：

- **职责分离**：不可变表面快照、实时内存 `SkillLoader`（通过 `SkillSurfaceSink` 接入）、工具池/三层覆盖求值与纯结构 v6 实现指纹下沉至 L3 [surface/](../surface/README.md)；跨会话 JSONL 重写与附件硬链接/复制下沉至 L2 [storage/fork.ts](../storage/fork.ts)；无锁只读扫描与钉死只读句柄打开封装在 `sessionReadOnly.ts`；`agentServer.ts` 专注服务生命周期、`SkillLoader` 1-to-1 延迟绑定/解绑排空、并发门禁与历史遗留 `skills.json` 尽力删除编排，`surfaceUpdate.ts` 专注 `updateSurface` 并发锁序、单写者守卫（`409 skill-loader-managed`）与 `tools_changed`/`skills_changed` 差量广播编排。
- **非阻塞异步 I/O 与细粒度并发门禁**：`openSession(sessionId, { signal? })`、`forkSession`、`deleteSession`、`listSessionSummaries` 与 `inspectSession` 全面采用 `fs/promises` 分块/定位异步 I/O；通过 per-`sessionId` 的 `exclusiveSessionOps`、`openingSessions`（并发双开幂等收敛、取消原子释放锁）与 `forkReaders`（在 `await surfaceGate.acquireRead()` 前同步注册保护分叉源免被并发 `deleteSession` 删除）协同，且 `server.close()` 先解绑并排空 `SkillLoader` 再等待全部在途更新/打开/读取/删除收尾。
- **100% 无锁只读摘要与检视（`sessionReadOnly.ts`）**：`listSessionSummaries()` 逐项容错返回 `ok | unsupported_schema | corrupt`（O(1) 复用 `manifest.summary` + 精确尾部增量推进［含 `session:meta.updatedAt` 与删空 `metadata` 清理］；尾部触及 `current`/`branch:*`/`rewind:*` 时回退只读 `Journal`；零加锁/零写盘，跳过并发 `ENOENT`）；`inspectSession(sessionId)` 钉死独立 `(fd, snapshotLimitOffset)` 并注入 `responseArtifactsDir`，容忍活跃写入者未换行半尾行而不截断、拦截 APFS 大小写别名（`404`）与旧 Schema（`409`），返回独立生命周期的 `SessionInspector`。
- **单一锁序原子热更新**：`updateSurface(patch)` 严格按 `updateMutex -> SurfaceReadWriteGate(write) -> 全已打开会话 commitMutex(sessionId 升序) -> 快照原子切换` 执行，配合 `AsyncLocalStorage` 重入守卫（`409 reentrant-surface-update`）、`SkillLoader` 绑定时的单写者拦截（`409 skill-loader-managed`）、活动分支收窄引用完整性检查（`409 surface-in-use` / `409 model-in-use`，仅扫描活动分支记录、活动排队 `pending-directive` 与在途 `pendingSpawn` 预留集［`pendingSpawnProfiles`/`pendingSpawnModels`］，不再扫描冻结分支，且无删除/改名时通过 `isSurfaceShrunk` O(1) 快路径跳过扫描）、`ToolRetirementTracker` 排空 Promise、兼容会话活动分支 `BINDING_KEY` 同步推进以及 `tools_changed` / `skills_changed` 差量事件扇出。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [agentServer.ts](agentServer.ts) | 定义 `AgentServer`、`AgentServerOptions`（支持互斥 `skills` 或 `skillLoader`、拒绝 `resolveSpawnMetadata`）、`CreateSessionOptions`（补齐出生绑定覆盖 `model?`/`effort?: ReasoningEffort \| null`/`maxOutputTokens?: number \| null`）、`OpenSessionOptions`（`signal?: AbortSignal`）、`ForkSessionOptions`，实现 `createAgentServer` 启动装配与 MCP 建连后的原子 `SkillLoader` 延迟绑定、双粒度排他锁与 per-`sessionId` 并发门禁、全生命周期（含 `responseArtifactsDir` 透传与 `deleteSession` 尽力清理历史遗留 `skills.json`）及有序 `close`（先解绑排空 `SkillLoader`） |
| [sessionReadOnly.ts](sessionReadOnly.ts) | 实现 `openPinnedInspectorAsync`（100% 无锁钉死只读 `(fd, snapshotLimitOffset)`、注入 `responseArtifactsDir`、防 APFS 大小写别名、半尾行容忍、返回 `SessionInspector`）与 `scanClosedSessionSummaryAsync`（O(1) `manifest.summary` + 精确尾部增量推进［含 `updatedAt` 与删空 `metadata`］、按需回退只读 `Journal`、逐项容错 `ok | unsupported_schema | corrupt` 与跳过并发 `ENOENT`） |
| [surfaceUpdate.ts](surfaceUpdate.ts) | 实现 `SurfaceReadWriteGate` 读写门与 `executeSurfaceUpdate`：编排单一锁序加锁、绑定 `SkillLoader` 时拦截外部 `skills` 写入（`409 skill-loader-managed`）、`isSurfaceShrunk` O(1) 快路径与活动分支收窄 `surface-in-use`（含预设与在途 `pendingSpawn`）/`model-in-use`（含 `pendingSpawnModels`）校验、闭包热换 `retired` 排空、兼容会话活动分支 `BINDING_KEY` 推进与 `tools_changed`/`skills_changed` 差量广播 |
