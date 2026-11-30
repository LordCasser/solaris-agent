# `server/` — 进程内服务宿主与跨会话管理

`server/` 是应用接入 SDK 的顶层入口（`createAgentServer`）：在进程内装配 `profiles`、`providers`、`registeredTools` 与 `mcpSources`，获取数据卷独占锁，维护已打开会话的内存注册表，并提供会话创建、打开、列举、静止删除与优雅关闭（单会话重绑定通过 `session.rebind(options?)` 完成）。

## 架构位置与职责边界

本模块处于最外层宿主边界，连接 [definitions/](../definitions/README.md)、[storage/](../storage/README.md) 与 [session/](../session/README.md)：

- **零业务 IAM 耦合**：移除全部 `authorize` / `Principal` 回调与主体过滤；`createSession`、`openSession`、`listSessions` 与 `deleteSession` 直接按 `sessionId` 和 `profileId` 运行。
- **声明式存储布局与双粒度排他锁保护**：支持通过 `storage` 配置中性锁名（默认 `.lock`）、目录布局（默认内聚 `'per-session-dir'`，可选 `'flat'`）、`sessionsDir`（支持 `''`）与 `journalFile`；默认 `lockScope: 'volume'` 持有 `dataDir` 独占锁至 `close()`，可选 `lockScope: 'session'` 按打开会话持锁以支持同 `dataDir` 下无 daemon 多进程并发操作不同会话。
- **装配校验与按会话可达集实现指纹**：一次性核验全部 `profiles`、模型目录、`registeredTools`、已连接的 `mcpSources` 及子对话委派目标工具边界，并按每个 Session 的根 Profile 及其可达委派子图计算确定性的 `implementationHash`（不因无关全局 Profile 漂移）。

## 核心能力

1. **按会话可达集的实现指纹（`implementation.ts`）**：`sessionImplementationDescriptor` 与 `implementationHash` 仅汇总从根 Profile 出发通过 `delegation.allowedProfiles` 可达的 Profile、引用的 Provider/Model 及绑定工具的完整声明（包含工具 `parameters` JSON Schema、`usagePrompt`、`idempotent`、`approvalPolicy`、`background` 及 `humanInteraction.approvalPolicy`），生成规范化 JSON 的 SHA-256 指纹供冷恢复与 `session.rebind()` CAS 核对。
2. **会话生命周期与跨会话安全点分叉（`agentServer.ts`）**：
   - `createSession({ profileId?, sessionId?, metadata?, initialTasks?, maxSessionTokens? })`：初始化根对话 `'main'`、`session:meta`、可选初始任务黑板与初始绑定指纹；若 `sessionId` 已存在抛出 `409 session-already-exists`（`session` 锁模式下先原子获取会话锁，冲突报 `409 session-already-open`）。支持可选 `resolveSpawnMetadata` 钩子为 `conversation_spawn` 子对话动态分配专属隔离 `metadata`。
   - `openSession(sessionId)`：只读冷开已存在会话，绝不自动启动新轮次或提前过期离线交互单（交由显式 `session.recover()` 统一结算）；`session` 锁模式下先验存在性再获取会话锁，避免为不存在的 `sessionId` 污染空目录，被他进程持有时以 `409 session-already-open` 拒绝。
   - `forkSession(sourceSessionId, { pointId?, newSessionId?, metadata? })`：从静止源会话或任意历史安全点 `pointId` 原子截取时间线记录并硬链接/复制被引用的内容寻址附件生成独立新会话（`session:meta.sessionId = newSessionId`）；在 `session` 锁模式下，指定 `pointId` 对外部源会话走严格只读零副作用快照（允许源会话被他进程活跃持有时无锁并发分叉），省略 `pointId` 时先获取源会话锁确认静止后释放，目标会话锁原子移交至返回的 `Session` 句柄。
   - `listSessions()` / `deleteSession(sessionId)`（校验 `hasActiveWork()`，未打开会话以只读 `Journal` 核验 `session:meta.sessionId` 与 `pointReady` 静止态，非静止返回 `409 session-busy`，跨进程持锁返回 `409 session-already-open`，`'per-session-dir'` 下持锁原子移出目录后释放锁并彻底清理，POSIX 下绝不在解锁后删除原锁文件）/ `profiles()` / `close()`。
   - **启动布局错配探测、MCP 防泄漏与大小写别名防线**：`createAgentServer` 在取得卷锁后、连接 `mcpSources` 前执行 `detectStorageLayoutMismatch`（错配时关锁并返 `409 storage-layout-mismatch`，且 MCP 建连失败时自动回滚释放全部连接与锁）；内存中维护基于日志 `(dev, ino)` 的文件身份反向表，防止大小写不敏感文件系统（macOS/Windows）下对已打开会话的大小写别名双写或误删。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [agentServer.ts](agentServer.ts) | 定义 `AgentServer`、`AgentServerOptions`（含 `storage` 与 `resolveSpawnMetadata`）、`CreateSessionOptions`、`ForkSessionOptions`，实现 `createAgentServer` 装配函数、双粒度排他锁调度、跨会话 `forkSession` 与会话生命周期管理 |
| [implementation.ts](implementation.ts) | 实现 `sessionImplementationDescriptor`、`implementationDescriptor` 与 `implementationHash`，计算按根 Profile 可达子图裁剪的确定性实现指纹 |
