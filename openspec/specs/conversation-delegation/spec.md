# conversation-delegation Specification

共同 Schema：`conversation-delegation@0.6.0`。

## Purpose

让 workflow 的调查 conversation 与 interactive 的主 conversation 使用相同的受监督父子执行机制，支持并行、有界递归、运行中协调和显式恢复。

## Requirements

### Requirement: 内建生命周期与通信工具
SDK SHALL 将跨 `Conversation` 编排能力拆分为职责正交的五个内置运行时工具：`conversation_spawn`、`conversation_observe`、`conversation_ask`、`conversation_send` 与 `conversation_cancel`（取代单一多态动作包装），并根据当前 `Conversation` 的委派与通信配置同源挂载对应工具 Schema 与 Layer 4a 系统提示词。

#### Scenario: 仅开启观测与通信而不允许继续派生的叶节点对话
- **WHEN** 处于最大深度的叶节点对话允许跨对话通信但 `remainingDepth = 0`
- **THEN** 请求中不挂载 `conversation_spawn`，但可按配置正常挂载并使用被允许的观测与通信工具

### Requirement: 稳定创建与并发上限
调用 `conversation_spawn` SHALL 在 `ConversationRegistry` 中分配稳定的 `conversationId`，显式绑定目标 `Profile` 与 `retention: 'persistent' | 'ephemeral'`，并校验父对话当前处于非 `'closed'` 状态的直接子对话数严格小于 `maxActiveChildren`。当已有子对话完成交付转入 `'closed'` 时，其占用的并发槽位 SHALL 立即释放。

#### Scenario: 幂等恢复与槽位动态周转
- **WHEN** 父对话在 `maxActiveChildren = 1` 下派生 `ephemeral` 子对话 `C1`，待 `C1` 收敛为 `'closed'` 后再次派生 `C2`
- **THEN** `C2` 创建成功并获得独立 `conversation:<C2>` 记录，两者历史互不覆盖

### Requirement: 代数双重边界
根 `Conversation` 的拓扑深度 `depth` SHALL 固定为 `0`，由父对话派生的子对话 `depth` 为 `parent.depth + 1`，且 `remainingDepth` 按 `min(parent.remainingDepth - 1, childProfile.maxSubtreeDepth)` 单调递减。当 `depth >= maxDepth` 或 `remainingDepth === 0` 时，SDK SHALL NOT 在工具 Schema 或 Layer 4a 系统提示词中挂载 `conversation_spawn`；创建提交边界 MUST 再次核验深度与活跃槽位，越界返回结构化深度限制错误。模型参数 SHALL NOT 覆盖父身份、深度或突破父对话的 `toolPool` 能力边界。

#### Scenario: 达到最大深度边界的子对话不再暴露派生工具
- **WHEN** 会话配置 `maxDepth = 2`，深度为 `2` 的孙对话启动采样
- **THEN** 其工具列表与系统提示词均不包含 `conversation_spawn`，且尝试伪造调用时被拒绝

### Requirement: 权限单向收紧与控制归属
跨 `Conversation` 控制边界 SHALL 完全由对话树拓扑与工具池策略决定，不依赖宿主三态鉴权：
1. 模型经 `conversation_spawn` 派生子对话时，子对话的 `toolPool` MUST 严格基于父对话工具池边界（绝不混入内存覆盖层、临时 `activeBinding` 收窄或准入状态）单调收敛：① 若父为 `locked`、或子 Profile 为 `locked`、或调用显式传入 `tools` 收窄数组，子对话强制为 `locked` 且 `tools = parentBoundaryTools ∩ childCapTools ∩ requestedTools?`；② 若父与子 Profile 均为 `dynamic` 且未传入 `tools` 收窄，子对话为 `dynamic` 且 MUST 显式物化 `allowedTools = parentStaticBoundary ∩ childProfile.tools` 及经确定性前缀交集代数 `intersectGroupPatterns(parentGroups, childProfile.toolPool.groups)` 计算并规范化的 `allowedGroups`；
2. `conversation_cancel` 仅允许严格祖先节点对后代节点发起；
3. 当通过 `reparent(conversationId, newParentId)` 调整父子归属后，后续祖先取消链与活跃子对话槽位统计立即对齐新父节点，而目标子树既有的 `toolPool`（含 `locked` 锁止态与 `allowedTools`/`allowedGroups` 上限）及单调 `remainingDepth` 保持永不扩张。

#### Scenario: locked 父对话与 dynamic 父对话委派派生严格执行单调收敛与前缀交集代数
- **WHEN** 用例 A：`locked` 父对话 `[read_file]` 委派派生引用 `dynamic` Profile 的子对话；用例 B：`dynamic` 父对话（`allowedTools: ['read_file']`, `allowedGroups: ['mcp:*']`）在临时内存禁用 `mcp:github` 期间，委派派生声明 `Profile.tools = ['read_file', 'exec_shell']` 与 `groups: ['mcp:gh*', '*']` 的 `dynamic` 子对话
- **THEN** 用例 A 子对话强制收敛为 `locked: ['read_file']`；用例 B 子对话物化 `allowedTools: ['read_file']`（不含 `exec_shell`）与 `allowedGroups: ['mcp:*']` 规范前缀交集，且内存禁用不被永久固化进子对话池边界

#### Scenario: reparent 后新父获得取消权而原父失去后代取消权
- **WHEN** 根对话 `R` 下有并列子对话 `A`、`B`，`A` 派生了孙对话 `C`，随后宿主执行 `reparent('C', 'B')`
- **THEN** 此后 `B` 可合法取消 `C`，而 `A` 再对 `C` 调用 `conversation_cancel` 将被拒绝并返回 `not-descendant`

### Requirement: 无采样的 IDLE 观测
内置 `conversation_observe` 工具 SHALL 支持非阻塞快照读取（`wait: false`）与零模型采样挂起等待（`wait: true`，运行于 `SuspendWait` 车道）：
- 当 `wait: false` 时，立即返回目标对话当前已提交生命周期状态、最新轮次摘要与结构化输出；
- 当 `wait: true` 时，观察者对话进入 `SuspendedWait` 相位且期间新增模型请求数为 `0`，一旦触发以下四类唤醒源之一即刻唤醒并写入真实终态 `role: 'tool'` 回执：
  1. 目标对话到达 `'idle'`、`'paused'`、`'closed'` 或发生 `reparent`；
  2. 目标对话向当前观察者投递了 `conversation_send` 消息；
  3. 观察者对话自身收到外部宿主的 `steer`、`interrupt` 或 `cancel` 指令；
  4. 达到 `timeoutMs` 等待上限（返回包含目标当前实时状态的超时快照回执而非未捕获异常）。

#### Scenario: 挂起等待子对话期间父对话收到宿主 steer 指令立即唤醒响应
- **WHEN** 父对话调用 `conversation_observe({ targetId: 'C1', wait: true })` 进入挂起等待，而 `C1` 仍在运行，此时宿主向父对话发送 `steer` 新指示
- **THEN** 父对话立即结束挂起并为 `conversation_observe` 写入包含中断原因与 `C1` 当前运行态的配对回执，随即在 `BoundaryCommit` 吸收宿主 `steer` 进入新一轮采样

### Requirement: Ask 使用冻结上下文的独立问答
内置 `conversation_ask` 工具 SHALL 基于目标对话的 `conversation.sideband` 原语执行跨对话咨询，并强制执行双端留痕：
- 严禁向自身发起 `conversation_ask`（自指调用立即返回结构化错误）；只要目标对话未处于不可读损坏态（含 `'idle'`、`'active'`、`'paused'` 或已 `'closed'`），均可基于其最新闭合边界快照与 `lockedTools`（`tool_choice: 'none'`）独立生成回答；
- 回答生成后，除了作为调用方的工具结果返回外，还 MUST 通过 `SidebandCommit.recordSyntheticExchange` 在被询问的目标未关闭对话侧登记一条 `conversation_consulted` 成对合成记录（包含提问方 `conversationId`、问题与本次给出的答复），防止目标对话在后续推理或连续咨询中产生前后矛盾。

#### Scenario: 向活跃子对话发起咨询后子对话自身后续推理感知已给出的承诺
- **WHEN** 协调对话对正在执行的子对话 `C1` 调用 `conversation_ask` 询问接口约定并收到答复 `V2`
- **THEN** 调用方获得 `V2` 回执，同时 `C1` 在下一步 `BoundaryCommit` 吸收 `conversation_consulted` 合成记录，后续采样上下文中完整保留其曾答复 `V2` 的事实

### Requirement: Send 的接纳与消费
内置 `conversation_send` 工具 SHALL 提供面向会话内其他非关闭对话的无损异步信箱投递，彻底废除因目标当前轮次已结束而丢弃或拒绝消息的行为：
1. **目标 `'idle'` 且 `retention: 'persistent'`**：消息原子写入目标持久信箱；当 `autoWake !== false`（默认开启）时，自动激活目标对话进入 `BoundaryCommit` 消费信箱并开启新一轮推理；若显式传入 `autoWake: false` 则保持 `'idle'` 留待下次唤醒一并消费；
2. **目标 `'active'` 或 `'paused'`**：消息原子写入目标持久信箱排队，目标对话在下一个 `BoundaryCommit`（或从 `'paused'` 恢复后）按 FIFO 顺序批量吸收；
3. **目标 `'closed'`（或自指投递）**：拒绝接纳并明确返回结构化错误 `target-closed`（或自指错误），绝不静默黑洞丢弃。

所有被目标消费的信箱消息 MUST 封装为 `conversation_inbox_delivery` 成对 `synthetic: true` 工具记录并携带发送方 `conversationId`，严禁注入为 `role: 'user'`。

#### Scenario: 向已处于 idle 的持久协作者对话发送消息自动唤醒新一轮处理
- **WHEN** 持久子对话 `Reviewer` 已完成上一轮回到 `'idle'`，主对话调用 `conversation_send({ targetId: 'Reviewer', message: '请复核补丁 #2' })`
- **THEN** 消息原子入箱并自动唤醒 `Reviewer` 在 `BoundaryCommit` 以 `conversation_inbox_delivery` 合成记录吸收该消息启动新一轮复核

#### Scenario: 向已 closed 的一次性子对话发送消息明确返回 target-closed
- **WHEN** `ephemeral` 子对话已完成并进入 `'closed'`，另一对话向其调用 `conversation_send`
- **THEN** 调用立即收到 `target-closed` 错误回执，不产生悬空未读信箱垃圾

### Requirement: 局部停止与父级收尾
对子 `Conversation` 执行取消或子对话自身异常终止 SHALL 仅收敛该子对话（及可选级联的其自身后代子树），将该结构化结果返回观测方，SHALL NOT 连带损毁父对话的运行状态；当父对话收到级联停止或会话关闭时，其名下所有未 `'closed'` 后代对话 MUST 在有限时间内完成收口配对并落盘。

#### Scenario: 单个子对话超时失败不影响父对话采纳其余子对话成果
- **WHEN** 父对话并发派生 `C1` 与 `C2`，其中 `C1` 被局部取消而 `C2` 正常产出结论
- **THEN** 父对话观测到 `C1` 的已取消状态与 `C2` 的成功结果，正常继续自身推理并收敛

### Requirement: 等待依赖必须无环
运行时 SHALL 维护会话级实时等待有向图 `DependencyWaitGraph`，覆盖所有活跃的 `conversation_observe(wait=true)` 与在途同步跨对话等待边。每次在 `BatchAdmit` 接纳新的阻塞等待请求前，MUST 同步检测加入边 `Caller -> Target` 后是否形成有向环（含自环、二元互等 `A <-> B` 及多元传递环 `A -> B -> C -> A`）；一旦成环，SHALL 立即拒绝该调用并返回结构化错误 `deadlock-detected`，保持原等待链正常推进而不发生死锁挂起。

#### Scenario: 三方传递等待环路在 BatchAdmit 被即时拦截
- **WHEN** `A` 正在等待 `B`、`B` 正在等待 `C`，此时 `C` 调用 `conversation_observe({ targetId: 'A', wait: true })`
- **THEN** `DependencyWaitGraph` 在 `BatchAdmit` 检出 `A -> B -> C -> A` 环路并立即向 `C` 返回 `deadlock-detected` 错误回执，`C` 继续执行不挂起从而使整条链路顺利解开

### Requirement: 同树内显式附件引用交接
跨 `Conversation` 消息投递携带可选 `artifactRef`（格式 `p1.<sha256>`）时，运行时 SHALL 校验该引用隶属于同一 `Session` 且对发送方当前分支可达的已闭合工具产出记录（或发送方已合法接收的同会话交接引用），跨会话、不存在或不可达引用统一返回 `artifact-not-found`。校验通过后，投递记录 SHALL 持久绑定最初真实原生产者的 `callRef`（多跳转发不覆盖原生产者身份），接收方无需拥有原生产工具即可通过 `read_artifact` 确定性分页读取，且不再执行宿主业务 `sources` 血缘重授权。

#### Scenario: 子对话产出大载荷产物并通过多跳转发由根对话直接分页读取
- **WHEN** 孙对话产出 `artifactRef` 交接给父对话，父对话再转发给未注册原采集工具的根对话
- **THEN** 交接记录保留孙对话原 `callRef`，根对话调用 `read_artifact` 成功读取原字节内容

### Requirement: 委派派生子对话只读继承父对话宿主隔离元数据并阻断模型伪造
内置跨对话派生工具 `conversation_spawn` 的参数 Schema SHALL NOT 暴露 `metadata` 字段（模型尝试传入 `metadata` 时 MUST 作为非法工具参数拒绝，防范 Confused Deputy 越权伪造沙盒或目录属性）；当父对话调用 `conversation_spawn` 派生子对话时，若宿主在 `AgentServerOptions` 配置了可选钩子 `resolveSpawnMetadata`，运行时 SHALL 调用该宿主钩子为新建子对话动态生成专属宿主 `metadata`（返回 `null` 时显式不绑定），未配置该钩子时默认只读继承父对话记录上绑定的宿主 `metadata`（若存在），并在 `ToolContext`、`ApprovalEvaluationContext`、`TurnValidationContext` 与 `TurnSettleContext` 中只读透传。

#### Scenario: 父对话调用 conversation_spawn 时子对话继承父宿主元数据且拒绝模型伪造 metadata
- **WHEN** 宿主为父对话绑定 `metadata: { sandboxId: 'sbx-host' }`（未配置 `resolveSpawnMetadata`），模型先尝试调用带 `metadata: { sandboxId: 'root' }` 的 `conversation_spawn`，被拒后按合法参数调用 `conversation_spawn`
- **THEN** 伪造 `metadata` 的调用以参数错误拒绝，合法调用创建的子对话自动继承 `metadata: { sandboxId: 'sbx-host' }` 并在领域工具 `ToolContext` 中可读

#### Scenario: 父对话并发调用 conversation_spawn 时由宿主钩子分配独立隔离元数据且拒绝模型伪造
- **WHEN** 宿主配置 `resolveSpawnMetadata` 按子对话 ID 分配独立 `{ worktree: '/tmp/wt-' + childId }`，模型先尝试传入伪造 `metadata` 被拒后并发派生 `C1` 与 `C2`
- **THEN** 伪造调用以 `invalid-arguments` 拒绝，`C1` 与 `C2` 各自持久化并透传互不冲突的独立 `worktree` 元数据；未配置钩子时自动继承父对话宿主 `metadata`

### Requirement: 跨对话任务黑板拓扑可见性与零采样观测摘要
对话级任务黑板（`TaskBoard`）SHALL 按目标对话声明的 `visibility`（`'self' | 'ancestors' | 'tree'`，开启黑板时缺省为 `'tree'`）实施纯拓扑只读隔离，且每个对话仅允许修改自身黑板：
- `'self'` 仅允许目标对话自身读取；`'ancestors'` 仅允许目标对话自身及其严格祖先节点读取；`'tree'` 允许同一 `Session` 对话树内所有未隔离对话读取；跨对话越权调用 `task_board({ action: 'read', conversationId })` 时 MUST 以 `board-access-denied`（403）拒绝；
- 调用 `conversation_observe` 观测目标对话时，对满足上述读权限的目标，返回的 `ObserveItem` SHALL 自动携带 `activeHeadline`（当前正在进行的事务标题）与 `taskBoard` 进度计数摘要，使父对话或协作者无需发起 `conversation_ask` 模型采样即可实时获知下游事务进展。

#### Scenario: 父对话通过 conversation_observe 零采样读取子对话当前正在进行的黑板事务与 visibility 隔离
- **WHEN** 子对话 `C_tree`（`visibility: 'tree'`）与私密子对话 `C_self`（`visibility: 'self'`）各自更新了黑板 `in_progress` 项，父对话调用 `conversation_observe` 另有一兄弟对话尝试 `task_board({ action: 'read', conversationId: 'C_self' })`
- **THEN** 父对话从 `C_tree` 的观测项直接获得 `activeHeadline` 与完成度计数，而对 `C_self` 的跨对话读取返回 `board-access-denied` 且不泄漏私密黑板内容
