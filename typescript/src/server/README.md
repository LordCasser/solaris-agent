# server:进程内运行时

server 装配部署资源并管理跨 session 生命周期:读取 channel/provider/tool 定义与宿主授权、凭证回调,创建或冷加载存储句柄,持有数据卷生命周期锁,返回公开的服务句柄。这里的 server 是管理多个 session 的进程内运行时,不是网络服务。

## 架构位置与职责边界

server 装配时取得数据卷单写者锁([storage.VolumeLock](../storage/lock.ts))并持有至 `close()`,不持有另一份 session 状态副本:每个 session 的记录与执行状态由 [session](../session/README.md) 句柄和 [storage](../storage/README.md) 管理。
- 它不替代 session 的输入提交边界,也不因外部连接断开关闭活动 session;
- HTTP 路由、SSE 编码、端口监听与部署信号处理由使用方实现。

扩展阅读:
- [arch_example/server/README.md](../../../arch_example/server/README.md);
- 共同合同:[session-service](../../../openspec/specs/session-service/spec.md)、[session-configuration](../../../openspec/specs/session-configuration/spec.md)。

## 当前能力

`createAgentServer` 对 `channels`、`providers`、`registeredTools` 与 `mcpSources` 的数组或普通对象容器各做一次浅快照。
- 随后每个 channel 声明和每个本地工具定义再做结构复制:JSON 字段经 `clone` 深拷贝,回调保持原引用,宿主再改原声明对象的 `limits`、`tools` 或 `parameters` 不会改变已装配行为;
- `mcpSources` 的元素不复制,已连接源仍是 `refreshMcpTools` 管理的同一实例。
- `createAgentServer({dataDir, channels, providers, registeredTools?, mcpSources?, authorize, resolveCredential, protocol?})` 已实现:校验回调可调用、逐 provider 声明校验并拒绝重复 id、构建 server 级工具注册表 `registeredTools`(经 `defineTool` 声明的 `ToolDefinition` 列表,重名 → `invalid-tool-name`;
- 缺省为空注册表)、
- 逐 channel 解析 `provider/model` 目录绑定(未知 provider → unknown-provider,未知 model → invalid-model),
- interactive channel 声明的每个工具名必须已在注册表内(未知名 → `invalid-channel`;与注册表的交集即该 channel 的用户工具上限)、
- workflow channel 的每个命名配置各自解析 `provider/model` 与 `tools`(逐配置 `invalid-channel`/`invalid-model`,F6 起 session 持有 `configurations` 绑定表;
- `tools` 三态——省略继承全部注册用户工具、`[]` 无用户工具、显式名单与该面求交,未注册名 `invalid-channel`)、声明 `delegation` 的 channel(interactive/workflow)的每个委派 target 按同一 conversation 配置形状与同一三态解析(interactive target 的可继承面是该 channel 已解析工具,workflow/loop target 继承全部注册用户工具;
- F7 起 session 持有 `delegation` 绑定表:声明里的 `maxGeneration`/`maxChildren` 原样冻结,`targets` 换成已解析的 `WorkflowBinding`;未声明委派则不传该字段)、在每个绑定解析完毕之后以这些有效用户工具面对采纳 channel 副本重建公开配置面(`main`=channel 已解析工具,workflow/loop 各配置与 `delegate:<target>`=`binding.tools`,generation 无工具;
- `tools` 选项=声明名单∩该面、默认=该面,宿主声明、默认值与 `availableHash` 不变;重建失败在建目录之前)、`mkdir` 数据目录、协议可注入(缺省 `chatCompletions`)。
- `channels` 接受任意已声明 kind([Channel](../definitions/channel.ts) 联合:generation/interactive/workflow),session 按 `kind` 分派 generation、interactive 与 workflow 三条路径,装配与卷锁逻辑不区分 kind;
- 注册表传递给每个 session 供工具链解析定义与证据来源。
- 装配即取得卷锁(他进程持有时 volume-already-open 409 + storage-owner 约束详情)。

`mcpSources` 是宿主已经 `connect` 过的 `McpToolSource` 列表,装配保持同步、不再连接。
- 未连接源在建目录与取卷锁之前拒绝 `invalid-channel`(details 恰好 `{toolSource: 宿主声明的 namePrefix, reason:'mcp-source-not-connected'}`,不回显启动命令、参数、env 或异常文本),非 `McpToolSource` 为 `invalid-tool`,均不产生 session 文件。
- 已列工具按 [definitions/mcpTool.ts](../definitions/mcpTool.ts) 转成与本地工具相同的 `ToolDefinition` 后并入同一注册表(重名 `invalid-tool-name`,保留名 `reserved-tool-name`,schema 超集 `invalid-channel`)。
- `refreshMcpTools(source)` 重连、重列并整体替换该源的注册面:本地工具与其他源不动;
- channel、workflow/loop 配置与 delegation target 重新解析——显式名单与新注册表求交、省略的声明重新继承当前可继承面,已不在注册面的名字只是从面中退出(调用落既有 `unknown-tool`),不拒绝刷新;
- `availableHash` 仍按声明冻结面重算,只取声明工具名(省略 `null`/显式 `[]`/名单三态),工具名单在注册面上的增减与 schema 变化都不移动哈希。
- 候选面完整校验后才切换;
- 失败沿旧面抛错并关掉新连接,成功后才关旧连接。
- 每次刷新在同一无 await 提交段里也用刷新后的有效用户工具面重建各采纳 channel 的公开配置面:此后新建的 session 恰好开放当前拥有的工具,创建更早的 session 保留自己冻结的创建快照,PUT 面外名字仍 `invalid-configuration`;
- 失败保持旧绑定、旧面与旧连接。
- 返回排序后的 `{added, removed}`。
- 未知源 `invalid-channel`(`reason:'unknown-mcp-source'`),已关闭 server `server-closed` 503。
- 正在驱动的 turn 沿轮首捕获的 schema 与派发面执行;
- 下一轮才读新面。
- 断连但不刷新时注册面保持,调用成败由执行结果表达。

`AgentServer.createSession({channel, sessionId, principal, metadata?})` 按 `(channel, sessionId)` 复合键注册与查找,先检查 server 关闭标志(close 后 → server-closed 503)。
- 同键幂等:内存 registry 命中先按持久记录核对归属(与冷开同一 `verifyLogged` 路径)——原 principal 的 namespace/id 与请求不符 → forbidden 403(记录无有效 owner 的旧会话可重开);
- 否则打开 `dataDir/<channel>/<sessionId>.jsonl`——日志为空(seq==0)则经 [session.Session.create](../session/README.md) 提交初始化批次(interactive 含主 conversation 与前缀,`session` 记录持久 `owner` 与可选 `metadata`),
- 已有日志则先核对持久记录再经 `Session.restore` 冷加载重放恢复:持久 `channel` 与请求不符为 corrupt-session 503(错位日志),
- 持久 `owner` 的 namespace/id 与请求 principal 不符为 forbidden 403(不暴露 session 是否存在),
- 无 owner 记录可重开;
- 恢复语义不变(已终态/blocked/已取消 input 返回原结果不重跑,未终态 input 与 interactive 的 running turn 等待显式恢复)。
- 初始化或重放被拒(如 corrupt-session/forbidden)时,被拒日志不进 registry:先静默释放其 Journal 句柄(吞掉关闭时的 ServiceError)再抛原始原因,不泄漏文件描述符。

`AgentServer.recover()` 为宿主显式恢复入口,对 registry 内所有 session 收尾未终态 input。
- `AgentServer.close()` 为 async:先对每个 session 协作取消并按停止等待界有界等待在途任务、再关闭 Journal,全部 session 处理完后关闭各 MCP 连接,再释放卷锁;
- 清理包在 try/finally 内——单个 session 或单个 MCP 连接的清理失败(ServiceError 或否)不阻断其余清理,server 必然置为 closed 且卷锁始终释放,首个失败在清理完成后抛出。
- 关闭只保留可恢复检查点,不写停止决定(关闭 ≠ 业务取消)。
- 单进程内存 registry;
- 恢复为按 createSession/openSession 逐 ID 惰性冷加载,无全卷扫描。
- 未实现:全卷扫描式冷恢复、并发许可、registry 并发屏障。

## 会话管理面(close-contract-gaps B)

- `createSession({channel, sessionId, principal, metadata?})` 可携带 JSON object metadata:显式非 object 在持久化前拒绝 `invalid-metadata`/400(零文件、零 session);
  - 合法 metadata 与 session 身份、归属在同一初始批原子保存(`session` 记录的 `metadata` 字段,省略或 null 保持缺省、不写键;对象内不可 JSON 序列化的值沿 Journal 既有 `invalid-json` 拒绝该批),幂等重试返回原 session 与**首存** metadata(重试参数不覆盖;已存在 session 上的非法 metadata 同样拒绝且零追加)。
- `openSession({channel, sessionId, principal})` 只打开已存在 session:入口先过当前 `read` 三态门(先于存在性解析,拒绝/不明对已知与未知 ID 得到同一拒绝,不泄露存在性);
  - registry 命中核对归属后返回原句柄(幂等),冷 session 经重放恢复并加入 registry,但打开不派发、不恢复——待恢复工作等待宿主显式 `recover()`。
  - 缺失、未初始化(空文件或撕裂的初始批)与已移除(墓碑)的 session 一律 `session-not-found`/404,不新建文件、空 session 或初始化记录。
- `listSessions({channel, principal})` 为授权只读列举:入口 `read` 三态门(`sessionId: null` 的 channel 级裁决,`Access.sessionId` 类型放宽为 `string | null`),registry 与磁盘冷日志合并为可见全集、按 sessionId 排序返回(合同未规定分页,给有界全集);
  - 每个交付项再逐项复核调用方当前 `read`(拒绝/不明即停止交付该条,其余照常),record 绑定其他 principal 的 session 不出现且不发生回调。
  - 列举不注册冷 session、不恢复、不调度、不创建;
  - 未初始化的孤儿日志跳过,错放/损坏日志如实抛 `corrupt-session`/503,不静默当作不存在。
- `deleteSession({channel, sessionId})` 仅删除静止 session:以目标 session 绑定的 principal 检查当前 `delete` 动作三态(缺失对象 404 且零回调——无归属主体可查);
  - 忙碌拒绝 `session-busy`/409 且**不隐式取消**——忙时判据复用 `session/timeline.openWork`/`records/timeline.hasOpenWork`(与 whenIdle/rewind 同源,含本语言仅内存的 `Submission.settling()` 实时项),另加一条「loop 调度仍持未来触发」(`session/loop.holdsNoWait`;
  - 等待下一时点的 loop 不可删,停止它们是显式 cancel 决定;`stoppedAt`/`blocked` 的静止 loop 可删)。
  - 检查与删除在调用方同步段内完成(无 await,接纳/停止无法插入),随后在 session 自己的 Journal 上提交 `deleted` 墓碑记录(串行提交边界内,不经 timeline 装饰),**先弹出 registry 并关闭观察者,再**删除 journal 文件、两个 artifacts 目录(本语言响应正文 `<sessionId>.artifacts/` 与工具证据 `<sessionId>/artifacts/` 各存一份)和 journal 旁的 `<sessionId>.skills` 快照;
  - unlink/rm 失败为 `storage-failed`/503(删除未完成)。
  - 缺失的快照视为已经不在。
  - 墓碑使清理中断的残件不再被任何入口呈现为有效 session:list 跳过、open 与重复 delete 补完清理后报 `session-not-found`/404(open 自身只读不代清理),同 ID create 先补完清理再初始化**全新对象**(旧句柄只影响旧对象);
  - `recover()` 只遍历 registry,已移除对象天然不会复活。

## 实现指纹与显式 rebind(close-contract-gaps C)

- **装配期实现标识**:
  - 每个 channel 在装配时按其声明冻结面计算全局实现标识 `availableHash`([implementation.ts](implementation.ts)),`createAgentServer` 校验 channel/provider/tool 后与解析绑定一起算出并随 `Binding` 传递。
  - 输入集是该 channel 声明冻结面中影响执行与恢复的部分——kind、
  - instructions、
  - 解析后的目录模型身份(`{provider: provider.id, entry: 完整 model 条目}`)、
  - 排序去重后的声明工具名(interactive 为 channel.tools 的归一结果;configuration 与 delegation target 为其 `tools` 声明,并在描述符里保留声明三态——省略为 `null`(继承)、显式 `[]`、名单为排序名,省略与显式空是不同部署声明因而哈希不同,不取刷新后的解析面)、
  - 影响恢复的 limits 子集 `maxModelCalls`/
  - `maxToolCalls`、
  - sampling、
  - workflow/loop 每个命名 configuration(instructions/model/sampling/排序工具名/end)、
  - delegation(各 target 同 configuration 形状 + `maxGeneration`/`maxChildren`)与 loop `intervalMs`;
  - provider 传输声明(baseUrl/auth)、凭证、回调、其他 channel 与 workflow/loop 各配置的 catalog 身份不入哈希(canonical 描述符只记配置声明的 model key,与 Python 参考一致)。
  - canonical JSON(排序键、无空白)→ sha256,同声明跨重启逐字节稳定。
- `createSession` 初始批原子首存 `binding` 记录(见 [records/binding](../records/README.md);boundHash=创建时 availableHash,与 session 身份、owner、可选 metadata 同一提交);
  - `view()`/list 项对有绑定 session 恒附 `implementation:{boundHash, availableHash, compatible}` 三元组(见 [session](../session/README.md) 与 [core/surface](../core/surface/README.md))。
  - 旧日志无 binding 记录的不虚构绑定(视图无该段、无恢复门)。
- `rebindSession({channel, sessionId, expectedHead, implementationHash})` 为显式重绑入口:以 session 绑定 principal 检查新 `configure` 动作三态;
  - 解析同 delete(活句柄直用,冷日志加载**不进 registry**,返回视图后关闭句柄,缺失/已移除 `session-not-found`/404)。
  - 错误优先级固化为「kind→格式→授权→业务」:非 interactive 直接 `unsupported-capability`/400(零 configure 回调,workflow checkpoint 不隐式迁移);
  - 形状非法 400(`expectedHead` 按 `{branchId, head}` 整形校验,与 Python 共享 `_expected` 同形);
  - 分支头或目标标识不匹配 409(`stale-branch`——整对与已提交 current 比对;`implementation-mismatch`——请求标识 ≠ 当前部署标识),不误接纳并发更新;
  - 静止判据复用 delete 的 open-work 源(在途调用、排队/待执行输入、待提交辅助投递、未收尾 child),忙碌 `session-busy`/409 且不隐式取消——interactive 的静止即条款的「初始或 turn 已收尾边界」。
  - 全部检查与提交共用一个无 await 同步段。
  - 成功**追加**新绑定快照(初始记录经 `versions()` 保留)、镜像 bound hash 并返回更新后视图(含 `implementation` 三元组);
  - 已绑定当前部署的同参重复 rebind 幂等成功且零追加。
  - 显式层非空时同一批写成 `{}`(已绑定且层已空则仍零追加),公开 values 回到创建快照的宿主默认。
  - rebind 不建 timeline 节点、不推进分支头、不改任何既有 input/历史/冻结 request/结果/检查点,也不改创建时的配置快照——只有其后新接纳的输入用新绑定。
  - 输入级选择的读取与替换见 [session](../session/README.md) 的 D1/D2。

## 文件

- `agentServer.ts`:
  - `AgentServerHandle`(宿主可用的运行时面:只读装配事实 `dataDir`/`authorize`/`resolveCredential`/`protocol`/`registry` 与会话入口 `createSession`/`openSession`/`listSessions`/`deleteSession`/`rebindSession`/`recover`/`refreshMcpTools`/`close`;
  - `createSession` 与 `openSession` 声明返回 [session/public.ts](../session/public.ts) 的 `SessionHandle`,
  - live session 映射与卷锁不在其上)、
  - `AgentServerOptions` 与 `CreateSessionRequest`/
  - `OpenSessionRequest`/
  - `ListSessionsRequest`/
  - `DeleteSessionRequest`/
  - `RebindSessionRequest` 请求类型、
  - `createAgentServer` 装配校验(provider 目录、工具注册表、channel 工具名解析)与逐 channel `availableHash` 计算、
  - `AgentServer`(实现 `AgentServerHandle`;
  - 卷锁持有、
  - closed 标志、
  - `(channel, sessionId)` 复合键内存 registry、
  - createSession 归属核对与惰性冷加载、
  - 可选 metadata 原子首存、
  - openSession 只开已有、
  - listSessions 授权只读列举与不注册的 `coldView`、
  - deleteSession 的 `deleted` 墓碑与 `clearSessionFiles` 文件清理、
  - `deleteBusy` 静止判据、
  - rebindSession 重绑入口与冷加载、
  - 被拒日志 `closeQuietly` 释放、
  - recover、
  - async close 收尾)以及模块级 `principalKey`/
  - `sessionKey`/
  - `closeQuietly`/
  - `verifyLogged`/
  - `loggedRecord`/
  - `metadataValue`/
  - `removed` helper 与 `conversationBinding`/
  - `delegationBinding`(F7:委派 target 与 workflow 配置共用同一解析,经 `resolveConversationTools` 按三态求交,interactive target 带上 channel 已解析工具作上限)与公开配置面重建三件套 `effectiveFaces`(选择器→有效用户工具名)/`rebuiltSurfaces`(按面重算 `freezeSurface`,
  - 只计算不采纳)/`adoptSurfaces`(在提交段把结果装到采纳 channel 上)。
  - `adoptChannel` 另把 channel 的公开配置快照、供装配重建的声明副本 `configurationDeclaration`、私有指令预设正文(`instructionPresets`,不进快照)和 knowledge 目录/`ids` 是否省略克隆进装配对象。
  - `createSession` 的初始批只把公开快照写进 session 记录;
  - skill 正文由 session 初始化另写到 `<sessionId>.skills`。
- `implementation.ts`:装配期 per-channel 实现标识——声明冻结面的 canonical JSON 描述符与 sha256(输入集与排除项见上方「实现指纹与显式 rebind」)。

上一级:[TypeScript README](../../README.md)