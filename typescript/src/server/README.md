# `server/` — 进程内服务宿主与跨会话管理

`server/` 负责在进程内装配通道、模型服务商、本机与 MCP 工具定义，获取数据卷独占锁，维护已打开会话的内存注册表，并提供会话创建、打开、列举、删除、显式重绑定（`rebindSession`）、显式恢复（`recover`）、MCP 工具刷新与优雅关闭入口。

## 架构位置与职责边界

本模块是应用接入 SDK 的顶层入口（`createAgentServer`）：

- **数据卷单写者保护**：装配成功时立即获取 `dataDir` 的 [VolumeLock](../storage/README.md) 并持有至 `close()`。
- **装配期完整性校验与深拷贝**：一次性核对所有 `providers`、`registeredTools`、`mcpSources`（要求传入时已完成 `connect()`）与 `channels` 的引用关系，解析每个通道与对话配置的三态工具集合，重建会话公开配置表面（`ConfigurationSurface`），并为每个通道计算确定性的实现指纹 `availableHash`。
- **会话生命周期管理**：维护 `(channel, sessionId)` 复合键的活跃会话表。冷查询（如 `listSessions` 对未打开会话的读取）只投影状态而不污染活跃会话表；静止删除（`deleteSession`）先写入 `deleted` 墓碑再移出注册表并清理磁盘文件。

## 核心能力

1. **每通道实现指纹计算（`implementation.ts`）**：
   - 按通道类型、固定指令、模型绑定、采样与恢复限额、排序后的声明工具名、非空 `deferredTools`、`execute.configurations`、`delegation` 目标配置及 `loop.intervalMs` 生成规范化 JSON 并计算 SHA-256 哈希（`availableHash`）。省略和空的延迟名单不进入指纹；目录刷新不改变这份声明身份。
   - `interactive` 通道声明了 `background` 时，该策略以通道层键 `background` 进入描述符，只写已声明字段：`{}` 表示启用并全取默认（配额 8、不允许 `detach`），显式 `undefined` 与省略等价。策略属于通道而不属于 delegation target 或 configuration：主对话与所有 child 共用同一份配额，所以这些描述符不含该键。启用后，该通道 main face 与 delegation face 中声明了 `background` 的工具定义（装配与刷新按同一规则从注册表选取，按名排序去重）以 `backgroundTools: {name: 策略}` 进入描述符，策略拼写与 [core/tool](../core/tool/README.md) 的定义指纹共用同一函数；冻结请求直接点名的工具若期限或 detach 资格变化，就是另一份部署。未启用实验的通道忽略工具 opt-in。未声明 `background` 的通道以及 `generation`/`workflow`/`loop` 的描述符没有这两个键，哈希与引入该字段之前完全相同。策略变化的再部署让旧会话 `compatible: false`，`recover` 按 `implementation-incompatible` 拒绝，须由显式 `rebindSession` 点名新哈希后才继续。
   - `interactive` 通道声明了 `toolScheduling`（项目 2 调度实验）时，该策略以通道层键 `toolScheduling` 进入描述符。能力档位静态固定：`mode: 'overlap'` 是轻量异步档，描述符先写 `mode: 'overlap'` 再写排序去重后的 `serialTools`；`mode: 'control'` 与省略 `mode` 是完整编排档，`{ mode: 'control' }` 在声明时规范化为 `{}`，因此描述符不写 `mode`，与 `{}` 同一份指纹。未声明 `toolScheduling` 的通道描述符没有该键，哈希与引入档位之前完全相同。省略 `background` 也同样把可达工具的 `background` 策略纳入 `backgroundTools`（服务是本实验自己的声明）。装配和 MCP 刷新都按通道的实际可达工具集合（main face、deferred 名单、各 delegation target face）核对调度合同，全部为 `invalid-channel` 并在发布任何新注册面之前生效：未启用时可达的 `background.kind: 'service'` 工具拒绝（`service-requires-tool-scheduling`）；`overlap` 档同样拒绝可达服务（`service-requires-control-mode`），因为该档不挂载生命周期控制工具；两档都只有服务可声明 `allowDetach`（`detach-requires-service`）。保留字段检查只适用于 `control`：根 schema 已占用 `queue_id`/`force_serial` 的工具定义或 delegation target 的 `end` schema 拒绝（`reserved-scheduling-field`）；`overlap` 不追加这些字段，业务工具可以合法拥有它们。`serialTools` 在两档装配时都要求名字已注册且在通道 `tools` 内；刷新不重复该项，注册表不再列出的名字如同通道自身 `tools` 一样退出工具面而保留声明与指纹。仅在全局注册表注册、该通道不可达的工具不影响这些检查；未启用调度的通道对同样的定义沿用项目 1 合同。
   - 对主模型、命名配置及委派目标使用的 Provider，精确 URL、非空 query、非空静态 header 或自定义认证头会启用网关指纹。启用后，哈希描述符纳入地址的选择和值、query、静态 header、有效协议与输出上限字段、认证方案、有效认证头和 `credentialRef`。header 名以小写计算，空映射和显式默认值与省略等价。同一引用轮换密钥值时，指纹保持不变。无网关扩展的通道沿用原有指纹。[共同恢复合同](../../../openspec/specs/model-catalog/spec.md#requirement-自定义网关绑定的恢复)
   - 会话创建时将 `boundHash = availableHash` 写入 `binding` 记录。冷开后显式 `recover` 按现有会话规则比较绑定，网关漂移会触发 `implementation-incompatible`（409）。
2. **会话管理（`createSession` / `openSession` / `listSessions` / `deleteSession` / `rebindSession`）**：
   - `createSession`：校验 `create` 权限与可选 JSON 对象 `metadata`，首次创建写入初始化批次，同 ID 重复调用核对归属后幂等返回原会话句柄。
   - `openSession`：先检查 `read` 权限再打开已存在的会话日志，缺失或已删除会话返回 `404 session-not-found`，不创建新文件也不自动触发调度。
   - `listSessions`：按 `sessionId` 字典序分页扫描通道会话，执行通道级与逐会话 `read` 权限过滤。
   - `deleteSession`：校验目标会话存在性、当前主体 `delete` 权限以及会话是否完全静止（无在途业务工作、无仍可能运行的后台任务，且无等待触发的 `loop` 调度）；静止时写入删除墓碑、失效旧句柄并清理日志文件与附件。
   - `rebindSession`：针对处于空闲安全边界的 `interactive` 会话，校验 `configure` 权限、`expectedHead` 与目标 `implementationHash` 后追加新绑定记录并将显式配置层重置为默认。
3. **MCP 工具热刷新（`refreshMcpTools`）**：重新连接并拉取指定 `McpToolSource` 的工具列表，原地更新服务级工具注册表与各通道的有效工具交集（不影响已创建会话锁定的 `availableHash` 与历史绑定）。`search_skills` 与 `load_skill` 经前缀映射后仍是保留名；装配或这次刷新撞上它们时，在发布任何新注册面之前拒绝，失败保留刷新前的整张工具面。通道是否启用技能发现不影响这次拒绝。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [agentServer.ts](agentServer.ts) | 定义 `AgentServerHandle` 与请求参数类型，实现 `createAgentServer` 装配函数与 `AgentServer` 类（卷锁持有、会话 CRUD、`rebindSession`、`recover`、`refreshMcpTools`、`close`）；`requireSchedulingTools` 在装配与刷新时按可达工具集合核对调度实验的服务、detach 与保留字段合同：`overlap` 拒绝可达服务且不检查保留字段，`control` 保留全部既有检查 |
| [implementation.ts](implementation.ts) | `implementationDescriptor` 构造包含自定义网关接入值、`interactive` 后台策略与 `toolScheduling` 调度策略声明的通道描述符（只写 `mode: 'overlap'`，`control` 是默认档不入键），`implementationHash` 计算规范化 JSON 的 SHA-256 指纹 |
