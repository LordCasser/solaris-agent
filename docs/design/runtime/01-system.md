# 1. 系统边界、工具双层隔离与对话合理性护栏

> **架构状态说明**：本章定义 Solaris Agent 分层运行时架构的部署前提、核心领域实体、单向模块依赖、**内置运行时工具与领域业务工具的双层隔离机制**、**业务鉴权外置与对话间合理性护栏原则**，以及对接统一 HITL 交互通道的工具执行门。

## 1.1 部署范围与双粒度锁模型

Solaris Agent 作为进程内原生 SDK 运行在业务自有服务器、容器或无守护进程的本地多终端 CLI 进程中，数据目录（`dataDir`）挂载持久化存储卷，并支持声明式 `storage.lockScope` 两种部署形态：

1. **卷级独占写锁（默认 `lockScope: 'volume'`）与会话级独占写锁（可选 `lockScope: 'session'`）**：
   - 云端长驻服务默认采用 `lockScope: 'volume'`：同一 `dataDir` 在任意时刻仅允许一个 `Server` 实例持有操作系统级非阻塞排他写锁（默认中性文件名 `.lock`，携带 `FD_CLOEXEC` / 不可继承属性，异常退出自动回收，绝不采用基于超时或 PID 文件的猜测式抢锁）。
   - 无守护进程的多终端本地应用（如多窗口 CLI）可声明 `lockScope: 'session'`：允许同一操作系统下多个独立 `Server` 共享同一 `dataDir` 并发操作互不重叠的 `Session`，对单会话持有独立排他锁（同会话冲突返 `409 session-already-open`），同时支持跨进程对活跃源会话的历史安全点执行零副作用只读 `forkSession(pointId)`。
2. **多会话并发与单写日志串行**：同一服务进程内可并发打开并运行任意多个独立的 `Session`；单个 `Session` 内部可同时活跃多个 `Conversation`，它们的模型流式请求与外部工具调用在锁外并发执行，而状态变更统一经由会话级单写日志队列（`SessionJournal`）串行落盘。
3. **多副本扩展边界**：本地 OS 文件锁省去了跨节点分布式事务与外部消息总线（不构成跨主机分布式锁承诺）。若云端生产环境需水平扩展多个服务容器，应在接入网关层按 `sessionId` 实施一致性路由，确保同一会话在单时刻仅由一个节点挂载读写。
4. **默认零隐式高危能力**：SDK 核心不内置本地 Shell、代码解释器或任意外部网络工具；一切外部业务查询或变更工具均须由宿主显式注册并装配到指定 `Profile`。

## 1.2 核心领域实体体系

运行时由一组职责正交、语义自洽的 Agent 领域实体构成：

| 领域实体 | 核心职责与持久化边界 |
|---|---|
| `Server` | 运行时装配根实例：持有数据卷独占锁，管理模型提供商目录（`providers`）、领域业务工具注册池（`registeredTools`）、角色画像目录（`profiles`）、全局交互默认配置与已打开会话句柄表 |
| `Profile` | 声明式角色画像与契约模板：定义一类对话的角色指令、候选模型范围、允许挂载的领域业务工具白名单、是否允许询问用户（`allowAskUser`）、委派上限、异步工具并发与互斥配置、上下文压缩配置与轮次交付策略（`CompletionPolicy`） |
| `Session` | 持久工作区与协作容器：维护单写事件日志 `journal.jsonl`、不可变附件库 `artifacts/`、对话注册表（`ConversationRegistry`）、统一 HITL 交互通道（`InteractionChannel`）与当前前台焦点标识 `foregroundConversationId` |
| `Conversation` | 有状态推理与执行载体：拥有唯一 `conversationId`、父子拓扑关系（`parentId`、`depth`）、存续策略（`retention: 'persistent' \| 'ephemeral'`）、当前生效绑定（`activeBinding`）、异步推理循环（`ReActLoop`）、多轨工具调度器（`ToolScheduler`）与上下文管理器（`ContextManager`） |
| `Turn` | 单轮活跃执行周期：一个 `Conversation` 从 `Idle` 待命态被外部指令或跨对话来信唤醒，直至满足 `CompletionPolicy` 闭合回 `Idle`（或归档为 `Closed`）的一次完整自治闭环；持有每轮独立重置的软配额计数器 |
| `Directive` | 幂等控制与配置变更事务：由控制切入时机 `Control`（`followUp` \| `steer` \| `interrupt` \| `cancel`）与无序正交行为集 `BehaviorSet`（追加消息、热切模型/推理强度、收放工具/技能等）组成 |
| `InteractionRequest` | 统一 HITL 交互通道上的持久化待决请求单：承载任意对话发起的 `ask_user` 提问或 `tool_approval` 权限审批，绑定有限截止时间 `expiresAt` 与默认超时回退策略 |
| `SidebandRun` | 对话级旁路采样实例：基于目标 `Conversation` 最新闭合上下文单元快照发起的无侵入单次采样任务，通过可配置的 `onComplete(output, commit)` 安全回写合成工具记录或上下文压缩视图 |
| `CompactionView` | 选择性区间压缩视图：由 `ContextManager` 维护的不可变上下文投影记录，描述闭合单元区间 `[u_1 .. u_N]` 中哪些片段原样保留（`keep`）、哪些片段替换为结构化摘要（`compact`） |

## 1.3 五层单向依赖架构

```mermaid
flowchart TB
    Host["1. 宿主编排与外部接入层：业务鉴权与流程编排 · 外部时钟/事件触发器 · HITL 消费对接 (HTTP/IM/工单/MQ)"]
    Interface["2. 会话服务接口层：Session 生命周期 · 对话注册操控 · Directive 事务 · InteractionChannel 接口 · Sideband · Watch"]
    Topology["3. 对话拓扑与交互通道层：ConversationRegistry · InteractionChannel · 跨对话协同 · DependencyWaitGraph"]
    Execution["4. 对话执行与上下文层：ReActLoop · ToolScheduler · ContextManager · SidebandRunner"]
    Foundation["5. 日志、配额看门狗与外部适配层：工具执行门 · 分层配额看门狗 · SessionJournal · 模型与工具适配器"]

    Host --> Interface --> Topology --> Execution --> Foundation
```

各层严格保持自上而下的单向依赖：

- **宿主编排层**负责业务身份认证、业务状态权限判定、多阶段流程控制以及选择何种通知渠道对接 `InteractionChannel`，不直接读写内部日志或调度队列；
- **拓扑与执行层**保障对话之间的拓扑合法性、HITL 挂起与超时兜底、状态机流转及并发协调，一切持久状态修改统一提交至 `SessionJournal`；
- **模型与工具适配器**作为受控外部 I/O 通道被调用，不在底层私自做隐式重试或越过 `SessionJournal` 提交状态。

## 1.4 内置运行时工具与领域业务工具的双层隔离

SDK 将工具体系严格划分为**内置运行时工具（Runtime Tools）**与**领域业务工具（Domain Tools）**两个独立层次：

### 1.4.1 内置运行时工具（Runtime Tools）

内置运行时工具由 SDK 核心定义与实现，按当前对话 `Profile` 开启的能力开关同源自动装配（同时同源注入第 4a 层提示词），**禁止宿主在 `registeredTools` 中注册同名工具覆盖**：

| 内置工具名 | 所属调度轨 | 自动装配条件 | 核心意图与职责 |
|---|---|---|---|
| `ask_user` | `SuspendWait` | `humanInteraction.allowAskUser === true` | 通过统一 `InteractionChannel` 向外部用户发起提问/选项确认并等待回复；超时未回默认返回超时提示给 LLM（详见 [第 20 章](20-human-interaction-channel.md)） |
| `submit_turn_output` | `ExclusiveTerminal` | `Profile.completion.mode` 为 `'strict'` 或 `'collaborative'` | 提交符合 `outputSchema` 的本轮结构化产出，并触发宿主 `validate` 确定性校验门 |
| `conversation_spawn` | `ImmediateControl` | 开启 `delegation` 且当前 `depth < maxDepthCeiling` | 按允许的子 `Profile` 派生受监督子对话并立即启动其首轮 `Turn` |
| `conversation_observe` | `ImmediateControl` / `SuspendWait` | 开启 `delegation` 或同树存在协同对话 | 即时查询目标对话状态（`wait=false`），或零采样挂起等待目标进展与外部信号唤醒（`wait=true`） |
| `conversation_ask` | `ConcurrentPool` | 开启跨对话协同能力 | 基于目标对话 `sideband` 发起只读快照问答，并在提问端与被问端双向留痕 |
| `conversation_send` | `ImmediateControl` | 开启跨对话协同能力 | 向目标对话收件箱可靠投递补充线索，并在目标处于 `Idle` 时按策略自动唤醒新轮次 |
| `conversation_cancel` | `ImmediateControl` | 开启 `delegation` | 级联取消并关闭调用方名下指定的后代子对话子树 |
| `background_task` | `ImmediateControl` / `SuspendWait` | 开启长驻后台任务或装配 `kind: 'service'` 常驻工具时按需挂载 | 查询、取消、解绑（`detach`）或显式挂起等待（`wait`）长驻后台任务与服务 |
| `read_artifact` | `ExclusiveSerial` | 启用大结果附件续读（默认开启） | 按 UTF-8 安全字节范围分页精读本对话已落盘的大体积工具原始证据 |
| `recall_context` | `ExclusiveSerial` | 启用压缩历史精读召回 | 检索并精读当前对话分支路径上已被压缩折叠的历史闭合单元内容 |
| `search_skills` / `load_skill` | `ImmediateControl` | `Profile.knowledge` 配置了按需技能集 | 在会话锁定的技能快照中检索并按需加载 `SKILL.md` 领域方法正文 |

此外，运行时内部用于将跨对话问答与收件箱来信写回历史上下文的配对工具名 **`conversation_consulted`** 与 **`conversation_inbox_delivery`** 属于**只写历史留痕标识（Synthetic History Symbols）**：它们仅出现在已提交历史消息的 `synthetic: true` 配对结构中，**不挂载到出站请求的 `tools` 可调声明表内**。

### 1.4.2 领域业务工具（Domain Tools）装配与边界锁定

1. **全局注册池（`server.registeredTools`）**：宿主在服务启动时统一登记领域工具的 `name`、`description`、`inputSchema`、执行函数 `execute`、幂等标识 `idempotent`、可选人工审批规则 `approvalPolicy`，以及**工具专属提示词说明 `usagePrompt`**（仅在装配该工具的对话中注入上下文第 4b 层，详见 [第 15.1 节](15-context.md#151-八层确定性请求组装管线)）。
2. **角色白名单（`profile.tools`）**：声明该 `Profile` 允许访问的领域工具上限（省略时默认为空列表 `[]`）。
3. **出生锁定与运行期动态收放（`birthTools` & `activeBinding.tools`）**：
   - 对话创建时计算 `birthTools = intersect(profile.tools, requestedTools)` 并写入 `ConversationRecord`，作为该对话不可突破的领域工具范围（后续执行 `reparent` 变更父对话亦不会串改或扩大 `birthTools`）。
   - 运行期宿主可通过 `Directive` 的 `BehaviorSet.tools` 在 `birthTools` 子集内动态收放当前轮可见工具面（保存于 `activeBinding.tools`）。
4. **远端 MCP 工具 Schema 快照锁定**：通过 Streamable HTTP 接入的远端 MCP 工具在会话初始化绑定时持久化名称、描述与参数 Schema 快照；恢复或后续派发前一旦发现远端同名工具 Schema 发生变更，立即以 `implementation-incompatible` 拒绝隐式派发。

## 1.5 职责边界：业务鉴权外置与对话间合理性护栏

Solaris Agent 不在 SDK 内部内置业务身份鉴权系统：当前请求者身份、租户归属与外部业务数据库访问权限完全由业务方在宿主网关、业务编排层或领域工具 `execute` 内部根据实时业务状态自行判定。SDK 内部仅专注保障 **`Conversation` 之间的结构与交互合理性**：

1. **父子拓扑与配额合理性**：校验父子归属关系有效、`reparent` 不产生自指或子树环路、委派层级不超过 `maxDepth` / `remainingDepth`、即时并发活跃子对话不超过 `maxActiveChildren`；
2. **跨对话控制边界合理性**：`conversation_cancel` 严格限制只能取消调用方自身后代子树 `Subtree(caller)` 内的子对话（禁止子撤父、兄弟互撤）；`conversation_ask` / `conversation_send` / `conversation_observe` 校验目标存在于同一 `Session`、非自指且存续状态合法；
3. **依赖等待无死锁合理性**：通过内存实时有向图 `DependencyWaitGraph` 拦截一切自等待、子等祖先、多对话循环互等以及会引发等待环路的 `reparent` 迁移；
4. **单对话能力与消息结构合理性**：确保对话仅能执行其 `birthTools` 与内置开关允许的工具（未开启 `allowAskUser` 则不可调用 `ask_user`），并严格维护工具调用配对闭合与闭合单元完整性。

## 1.6 工具执行门与对接统一通道的审批挂起门

模型输出的每一个领域工具调用在触发宿主 `execute()` 函数前，依次经过四步确定性执行门校验：

```mermaid
flowchart LR
    Step1["1. 参数解析、工具范围与大参数附件化\n(prepared / preparedArtifact)"] --> Step2["2. 轮次状态与单轮配额核验"]
    Step2 --> Step3{"3. 人工审批策略判定\n(allow / deny / require_approval)"}
    Step3 -- "require_approval" --> Hold["向 InteractionChannel 投递 tool_approval 单\n释放业务并发槽位并 await 结果\n(绑定有限 approvalTimeoutMs)"]
    Hold -- "resolve({approved:true})" --> Step4["4. 落盘 dispatchStarted: true\n调用宿主 execute()"]
    Step3 -- "allow" --> Step4
    Hold -- "驳回 或 超时未审批" --> Fail["默认跳过 execute() 使该次工具调用失败\n生成 isError:true 回执返回 LLM"]
    Step3 -- "deny" --> Fail
```

1. **工具范围校验与大参数不可变转存**：核验该工具属于当前对话激活的 `activeBinding.tools` 并校验 JSON Schema；超过 `8192` 字节的大参数先原子写入 `artifacts/<sha256>` 保存 `preparedArtifact` 引用。
2. **轮次资格与单轮配额核验**：核对所属对话未处于取消清场路径、未超出单轮工具调用上限 `maxTurnToolCalls`。
3. **对接统一 `InteractionChannel` 的权限审批门（详见 [第 20.3.3 节](20-human-interaction-channel.md#2033-内置机制二tool_approval-工具权限审批门)）**：
   - 领域工具声明 `approvalPolicy: 'always'` 或 `evaluateApproval` 返回 `require_approval` 时，执行门向 `session.interactions` 写入 `kind: 'tool_approval'` 待决单（尚未写 `dispatchStarted`，崩溃完全安全），立即释放 `ConcurrentPool` 槽位并异步等待通道结算；
   - 宿主通过通道回填批准则推进至第 4 步派发；回填驳回或**到达 `approvalTimeoutMs` 超时未审批**时，默认一律跳过宿主 `execute()`，将该工具调用标记为失败并返回配对错误回执给 LLM，绝不永久阻塞或超时盲目放行。
4. **派发前持久留痕与崩溃重入保护**：调用外部 `execute()` 前必须先持久化 `dispatchStarted: true`。崩溃恢复时，声明 `idempotent: true` 的工具可安全重执行；非幂等已派发工具一律收敛为 `result-unknown` 错误回执。

## 1.7 工具原始证据与 8 KiB 有界模型投影分离

1. **全量证据附件化**：工具原始输出超过 `8192` UTF-8 字节时，完整保存至 `artifacts/<sha256>`，调用记录仅保留 `{ artifactRef, bytes }`。
2. **有界模型可见回执**：进入模型上下文的回执正文限制在 `8192` UTF-8 字节以内，超限部分附带 `artifactRef` 供模型按需调用 `read_artifact({ artifactRef, offset, limit })` 分页读取。
3. **单批原子闭合**：原始证据引用、格式化投影与工具状态更新在同一 JSONL 提交行原子落盘。
