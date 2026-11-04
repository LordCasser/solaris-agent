# server:进程内运行时

server 装配部署资源并管理跨 session 生命周期:读取 channel/provider/tool 定义与宿主授权、凭证回调,创建或冷加载存储句柄,持有数据卷生命周期锁,返回公开的服务句柄。这里的 server 是管理多个 session 的进程内运行时,不是网络服务。

## 架构位置与职责边界

server 装配时取得数据卷单写者锁([storage.VolumeLock](../storage/lock.ts))并持有至 `close()`,不持有另一份 session 状态副本:每个 session 的记录与执行状态由 [session](../session/README.md) 句柄和 [storage](../storage/README.md) 管理。它不替代 session 的输入提交边界,也不因外部连接断开关闭活动 session;HTTP 路由、SSE 编码、端口监听与部署信号处理由使用方实现。

扩展阅读:[arch_example/server/README.md](../../../arch_example/server/README.md);共同合同:[session-service](../../../openspec/specs/session-service/spec.md)、[session-configuration](../../../openspec/specs/session-configuration/spec.md)。

## 当前能力

`createAgentServer({dataDir, channels, providers, registeredTools?, authorize, resolveCredential, protocol?})` 已实现:校验回调可调用、逐 provider 声明校验并拒绝重复 id、构建 server 级工具注册表 `registeredTools`(经 `defineTool` 声明的 `ToolDefinition` 列表,重名 → `invalid-tool-name`;缺省为空注册表)、逐 channel 解析 `provider/model` 目录绑定(未知 provider → unknown-provider,未知 model → invalid-model),interactive channel 声明的每个工具名必须已在注册表内(未知名 → `invalid-channel`;与注册表的交集即该 channel 的用户工具上限)、workflow channel 的每个命名配置各自解析 `provider/model` 与 `tools`(逐配置 `invalid-channel`/`invalid-model`,F6 起 session 持有 `configurations` 绑定表)、声明 `delegation` 的 channel(interactive/workflow)的每个委派 target 按同一 conversation 配置形状解析(F7 起 session 持有 `delegation` 绑定表:声明里的 `maxGeneration`/`maxChildren` 原样冻结,`targets` 换成已解析的 `WorkflowBinding`;未声明委派则不传该字段)、`mkdir` 数据目录、协议可注入(缺省 `chatCompletions`)。`channels` 接受任意已声明 kind([Channel](../definitions/channel.ts) 联合:generation/interactive/workflow),session 按 `kind` 分派 generation、interactive 与 workflow 三条路径,装配与卷锁逻辑不区分 kind;注册表传递给每个 session 供工具链解析定义与证据来源。装配即取得卷锁(他进程持有时 volume-already-open 409 + storage-owner 约束详情)。`AgentServer.createSession({channel, sessionId, principal})` 按 `(channel, sessionId)` 复合键注册与查找,先检查 server 关闭标志(close 后 → server-closed 503)。同键幂等:内存 registry 命中先核对归属——原 principal 的 namespace/id 与请求不符 → forbidden 403(记录无有效 owner 的旧会话可重开);否则打开 `dataDir/<channel>/<sessionId>.jsonl`——日志为空(seq==0)则经 [session.Session.create](../session/README.md) 提交初始化批次(interactive 含主 conversation 与前缀,`session` 记录持久 `owner`),已有日志则先核对持久记录再经 `Session.restore` 冷加载重放恢复:持久 `channel` 与请求不符为 corrupt-session 503(错位日志),持久 `owner` 的 namespace/id 与请求 principal 不符为 forbidden 403(不暴露 session 是否存在),无 owner 记录可重开;恢复语义不变(已终态/blocked/已取消 input 返回原结果不重跑,未终态 input 与 interactive 的 running turn 等待显式恢复)。初始化或重放被拒(如 corrupt-session/forbidden)时,被拒日志不进 registry:先静默释放其 Journal 句柄(吞掉关闭时的 ServiceError)再抛原始原因,不泄漏文件描述符。

`AgentServer.recover()` 为宿主显式恢复入口,对 registry 内所有 session 收尾未终态 input。`AgentServer.close()` 为 async:先对每个 session 协作取消并按停止等待界有界等待在途任务、再关闭 Journal,全部 session 处理完才释放卷锁;清理包在 try/finally 内——单个 session 清理失败(ServiceError 或否)不阻断其余 session,server 必然置为 closed 且卷锁始终释放,首个失败在清理完成后抛出。关闭只保留可恢复检查点,不写停止决定(关闭 ≠ 业务取消)。单进程内存 registry;恢复为按 createSession 逐 ID 惰性冷加载,无全卷扫描。未实现:open/list/delete 独立入口、全卷扫描式冷恢复、并发许可、registry 并发屏障(F11+)。

## 文件

- `agentServer.ts`:`AgentServerOptions`/`CreateSessionRequest` 类型、`createAgentServer` 装配校验(provider 目录、工具注册表、channel 工具名解析)、`AgentServer`(卷锁持有、closed 标志、`(channel, sessionId)` 复合键内存 registry、createSession 归属核对与惰性冷加载、被拒日志 `closeQuietly` 释放、recover、async close 收尾)以及模块级 `principalKey`/`sessionKey`/`closeQuietly`/`verifyLogged` helper 与 `conversationBinding`/`delegationBinding`(F7:委派 target 与 workflow 配置共用同一解析)。

上一级:[TypeScript README](../../README.md)