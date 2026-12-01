# `server/` — 进程内服务宿主、非阻塞异步生命周期、无锁只读检视与单一原子热更新编排（L5）

`server/` 是应用接入 SDK 的顶层入口（`createAgentServer`）：在进程内装配并持有不可变版本化宿主表面 [HostSurfaceSnapshot](../surface/README.md)（含 `skills` 与 `resolveSpawn`），管理排他锁与已打开会话的内存注册表，提供非阻塞异步会话生命周期（`createSession`、`openSession`、`forkSession`、`deleteSession`、`listSessions`）、逐项容错摘要枚举（`listSessionSummaries`）、100% 无锁只读检视（`inspectSession`）、只读工具/技能枚举（`listTools`、`listSkills`）以及单一原子热更新编排 `updateSurface(patch)`。

## 架构位置与职责边界

本模块位于 **L5** 最外层宿主边界，向下编排 [definitions/](../definitions/README.md)、[storage/](../storage/README.md)（含 [storage/fork.ts](../storage/fork.ts)）、[surface/](../surface/README.md) 与 [session/](../session/README.md)：

- **职责分离**：不可变表面快照、工具池/三层覆盖求值、卷级 CAS 技能快照与两阶段刷新、纯结构 v6 实现指纹下沉至 L3 [surface/](../surface/README.md)；跨会话 JSONL 重写、附件硬链接/复制与轻量 `skills.json` 复制下沉至 L2 [storage/fork.ts](../storage/fork.ts)；无锁只读扫描与钉死只读句柄打开封装在 `sessionReadOnly.ts`；`agentServer.ts` 专注服务生命周期与并发门禁编排，`surfaceUpdate.ts` 专注 `updateSurface` 并发锁序编排。
- **非阻塞异步 I/O 与细粒度并发门禁**：`openSession(sessionId, { signal? })`、`forkSession`、`deleteSession`、`listSessionSummaries` 与 `inspectSession` 全面采用 `fs/promises` 分块/定位异步 I/O；通过 per-`sessionId` 的 `exclusiveSessionOps`、`openingSessions`（并发双开幂等收敛、取消原子释放锁）与 `forkReaders`（在 `await surfaceGate.acquireRead()` 前同步注册保护分叉源免被并发 `deleteSession` 删除）协同，且 `server.close()` 完整等待全部在途打开/读取收尾。
- **100% 无锁只读摘要与检视（`sessionReadOnly.ts`）**：`listSessionSummaries()` 逐项容错返回 `ok | unsupported_schema | corrupt`（O(1) 复用 `manifest.summary` + 精确尾部增量推进；尾部触及 `current`/`branch:*`/`rewind:*` 时回退只读 `Journal`；零加锁/零写盘，跳过并发 `ENOENT`）；`inspectSession(sessionId)` 钉死独立 `(fd, snapshotLimitOffset)`，容忍活跃写入者未换行半尾行而不截断、拦截 APFS 大小写别名（`404`）与旧 Schema（`409`），返回独立生命周期的 `SessionInspector`。
- **单一锁序原子热更新**：`updateSurface(patch)` 严格按 `updateMutex -> SurfaceReadWriteGate(write) -> 全已打开会话 commitMutex(sessionId 升序) -> 快照原子切换` 执行，配合 `AsyncLocalStorage` 重入守卫（`409 reentrant-surface-update`）、全分支引用完整性检查（`409 surface-in-use` / `409 model-in-use` / `409 skill-in-use`）、`ToolRetirementTracker` 排空 Promise、按会话可达 Profile 两阶段原子技能刷新与兼容会话活动分支 `BINDING_KEY` 同步推进。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [agentServer.ts](agentServer.ts) | 定义 `AgentServer`、`AgentServerOptions`（含 `skills`、`resolveSpawn`，拒绝 `resolveSpawnMetadata`）、`CreateSessionOptions`、`OpenSessionOptions`（`signal?: AbortSignal`）、`ForkSessionOptions`，实现 `createAgentServer` 启动装配与 MCP 建连、双粒度排他锁与 per-`sessionId` 并发门禁（`exclusiveSessionOps`/`openingSessions`/`forkReaders`）、`createSession`/`openSession`/`forkSession`/`deleteSession`/`listSessions`/`listSessionSummaries`/`inspectSession`/`listTools`/`listSkills`/`close` 全生命周期 |
| [sessionReadOnly.ts](sessionReadOnly.ts) | 实现 `openPinnedInspectorAsync`（100% 无锁钉死只读 `(fd, snapshotLimitOffset)`、防 APFS 大小写别名、半尾行容忍、返回 `SessionInspector`）与 `scanClosedSessionSummaryAsync`（O(1) `manifest.summary` + 精确尾部增量推进、按需回退只读 `Journal`、逐项容错 `ok | unsupported_schema | corrupt` 与跳过并发 `ENOENT`） |
| [surfaceUpdate.ts](surfaceUpdate.ts) | 实现 `SurfaceReadWriteGate` 读写门与 `executeSurfaceUpdate`：编排单一锁序加锁、全分支 `surface-in-use`（含预设）/`model-in-use`/`skill-in-use` 校验、闭包热换 `retired` 排空、按会话卷级 CAS + `skills.json` v2 两阶段热刷新、兼容会话活动分支 `BINDING_KEY` 推进与 `tools_changed` 差量广播 |
