# `server/` — 进程内服务宿主与跨会话管理

`server/` 是应用接入 SDK 的顶层入口（`createAgentServer`）：在进程内装配 `profiles`、`providers`、`registeredTools` 与 `mcpSources`，获取数据卷独占锁，维护已打开会话的内存注册表，并提供会话创建、打开、列举、静止删除与优雅关闭（单会话重绑定通过 `session.rebind(options?)` 完成）。

## 架构位置与职责边界

本模块处于最外层宿主边界，连接 [definitions/](../definitions/README.md)、[storage/](../storage/README.md) 与 [session/](../session/README.md)：

- **零业务 IAM 耦合**：移除全部 `authorize` / `Principal` 回调与主体过滤；`createSession`、`openSession`、`listSessions` 与 `deleteSession` 直接按 `sessionId` 和 `profileId` 运行。
- **单写者数据卷保护**：装配成功时立即获取 `dataDir` 的 [VolumeLock](../storage/README.md) 并持有至 `close()`。
- **装配校验与按会话可达集实现指纹**：一次性核验全部 `profiles`、模型目录、`registeredTools`、已连接的 `mcpSources` 及子对话委派目标工具边界，并按每个 Session 的根 Profile 及其可达委派子图计算确定性的 `implementationHash`（不因无关全局 Profile 漂移）。

## 核心能力

1. **按会话可达集的实现指纹（`implementation.ts`）**：`sessionImplementationDescriptor` 与 `implementationHash` 仅汇总从根 Profile 出发通过 `delegation.allowedProfiles` 可达的 Profile、引用的 Provider/Model 及绑定工具的完整声明（包含工具 `parameters` JSON Schema、`usagePrompt`、`idempotent`、`approvalPolicy`、`background` 及 `humanInteraction.approvalPolicy`），生成规范化 JSON 的 SHA-256 指纹供冷恢复与 `session.rebind()` CAS 核对。
2. **会话生命周期与跨会话安全点分叉（`agentServer.ts`）**：
   - `createSession({ profileId?, sessionId?, metadata?, initialTasks?, maxSessionTokens? })`：初始化根对话 `'main'`、`session:meta`、可选初始任务黑板与初始绑定指纹；若 `sessionId` 已存在抛出 `409 session-already-exists`。支持可选 `resolveSpawnMetadata` 钩子为 `conversation_spawn` 子对话动态分配专属隔离 `metadata`。
   - `openSession(sessionId)`：只读冷开已存在会话，绝不自动启动新轮次或提前过期离线交互单（交由显式 `session.recover()` 统一结算）。
   - `forkSession(sourceSessionId, { pointId?, newSessionId?, metadata? })`：从静止源会话或任意历史安全点 `pointId` 原子截取时间线记录并硬链接/复制不可变 `.artifacts/` 附件生成独立新会话（`session:meta.sessionId = newSessionId`）。
   - `listSessions()` / `deleteSession(sessionId)`（校验 `hasActiveWork()`，活跃时返回 `409 session-busy`，静默时关闭句柄并清理 `.jsonl`/`.artifacts`/`.index`/`.skills.json`）/ `profiles()` / `close()`。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [agentServer.ts](agentServer.ts) | 定义 `AgentServer`、`AgentServerOptions`（含 `resolveSpawnMetadata`）、`CreateSessionOptions`、`ForkSessionOptions`，实现 `createAgentServer` 装配函数、跨会话 `forkSession` 与会话生命周期管理 |
| [implementation.ts](implementation.ts) | 实现 `sessionImplementationDescriptor`、`implementationDescriptor` 与 `implementationHash`，计算按根 Profile 可达子图裁剪的确定性实现指纹 |
