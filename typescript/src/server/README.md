# `server/` — 进程内服务宿主与单一原子热更新编排（L5）

`server/` 是应用接入 SDK 的顶层入口（`createAgentServer`）：在进程内装配并持有不可变版本化宿主表面 [HostSurfaceSnapshot](../surface/README.md)，管理排他锁与已打开会话的内存注册表，提供会话生命周期（`createSession`、`openSession`、`forkSession`、`deleteSession`、`listSessions`）、只读工具枚举 `listTools(filter?)` 以及单一原子热更新编排 `updateSurface(patch)`。

## 架构位置与职责边界

本模块位于 **L5** 最外层宿主边界，向下编排 [definitions/](../definitions/README.md)、[storage/](../storage/README.md)（含 [storage/fork.ts](../storage/fork.ts)）、[surface/](../surface/README.md) 与 [session/](../session/README.md)：

- **职责分离**：不可变表面快照、工具池/三层覆盖求值、两阶段技能快照与实现指纹下沉至 L3 [surface/](../surface/README.md)；跨会话 JSONL 重写与附件硬链接/复制下沉至 L2 [storage/fork.ts](../storage/fork.ts)；`server/` 自身仅保留服务生命周期管理（`agentServer.ts`）与 `updateSurface` 并发锁序编排（`surfaceUpdate.ts`）。
- **声明式存储布局与双粒度排他锁保护**：支持中性锁名（默认 `.lock`）、目录布局（默认 `'per-session-dir'`，可选 `'flat'`）与 `lockScope: 'volume' | 'session'`；大小写不敏感文件系统别名由内存 `(dev, ino)` 反向表与首行元信息校验双层拦截。
- **单一锁序原子热更新**：`updateSurface(patch)` 严格按 `updateMutex -> SurfaceReadWriteGate(write) -> 全已打开会话 commitMutex(sessionId 升序) -> 快照原子切换` 执行，配合 `AsyncLocalStorage` 重入守卫（`409 reentrant-surface-update`）、全分支引用完整性检查、`ToolRetirementTracker` 排空 Promise、两阶段原子技能刷新与兼容会话 `BINDING_KEY` 同步推进。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [agentServer.ts](agentServer.ts) | 定义 `AgentServer`、`AgentServerOptions`、`CreateSessionOptions`、`ForkSessionOptions`，实现 `createAgentServer` 启动装配与 MCP 建连、双粒度排他锁管理、`createSession`/`openSession`/`forkSession`/`deleteSession`/`listSessions`/`listTools`/`close` 全生命周期 |
| [surfaceUpdate.ts](surfaceUpdate.ts) | 实现 `SurfaceReadWriteGate` 读写门与 `executeSurfaceUpdate`：编排单一锁序加锁、全分支 `surface-in-use`/`model-in-use` 校验、闭包热换 `retired` 排空、两阶段技能热刷新、兼容会话 `BINDING_KEY` 推进与 `tools_changed` 差量广播 |
