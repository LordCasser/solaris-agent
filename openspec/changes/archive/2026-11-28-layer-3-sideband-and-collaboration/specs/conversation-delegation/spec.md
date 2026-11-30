## MODIFIED Requirements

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

### Requirement: 等待依赖必须无环
运行时 SHALL 维护会话级实时等待有向图 `DependencyWaitGraph`，覆盖所有活跃的 `conversation_observe(wait=true)` 与在途同步跨对话等待边。每次在 `BatchAdmit` 接纳新的阻塞等待请求前，MUST 同步检测加入边 `Caller -> Target` 后是否形成有向环（含自环、二元互等 `A <-> B` 及多元传递环 `A -> B -> C -> A`）；一旦成环，SHALL 立即拒绝该调用并返回结构化错误 `deadlock-detected`，保持原等待链正常推进而不发生死锁挂起。

#### Scenario: 三方传递等待环路在 BatchAdmit 被即时拦截
- **WHEN** `A` 正在等待 `B`、`B` 正在等待 `C`，此时 `C` 调用 `conversation_observe({ targetId: 'A', wait: true })`
- **THEN** `DependencyWaitGraph` 在 `BatchAdmit` 检出 `A -> B -> C -> A` 环路并立即向 `C` 返回 `deadlock-detected` 错误回执，`C` 继续执行不挂起从而使整条链路顺利解开
