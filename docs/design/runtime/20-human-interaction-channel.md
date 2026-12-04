# 20. 统一 HITL 交互通道与内置人机工具规范

> **架构状态说明**：本章定义 `v0.20.0`（Schema v7，`human-interaction@0.1.0`）面向人机回环（Human-in-the-Loop, HITL）的底层原语——**统一外部交互通道（`InteractionChannel`）**，涵盖其**非破坏性持久化待回复队列语义**、按对话同源装配的 `ask_user` 工具、释放并发槽位的 `tool_approval` 审批门控、与委派时钟冻结的 POSIX `SIGTTIN` 双向唤醒联动，以及防永久阻塞的强制有限超时回退与崩溃恢复语义。

## 20.1 设计定位与核心原则

作为嵌入式运行时 SDK，Solaris Agent **不感知也不绑定任何具体外部通知或审批形态**（HTTP/SSE、Slack/飞书/企微卡片、CLI、邮件工单或 MQ 均由宿主层对接）。SDK 严格聚焦做好两件事：

1. **传输无关的非破坏性持久化待回复通道（`session.interactions`）**：会话内任意 `Conversation` 均可挂入结构化待回复请求并零业务槽位 `await` 结果；推模式通知与拉模式查询均绝不销毁 `'pending'` 记录，彻底杜绝网络闪断或前端刷新丢单。
2. **在同一通道之上实现 `ask_user` 与 `tool_approval` 并强制有限超时回退**：每条待回复记录必须绑定有限截止时间 `expiresAt` 与确定性超时降级策略，彻底消除对话永久僵死。

## 20.2 `InteractionChannel`：非破坏性持久化待回复队列协议

```mermaid
flowchart LR
    subgraph ConvLayer["任意 Conversation 实例"]
      AskTool["内置工具 ask_user\n(按 allowAskUser 单调开关同源装配)"]
      AppGate["工具执行门 tool_approval\n(按工具 approvalPolicy 触发)"]
    end

    subgraph Channel["Session.interactions 持久化待回复队列 (SessionJournal 落盘)"]
      Queue["待回复集合 interaction:<id> (status = 'pending')\n推拉均不销毁 · 仅成功 resolve / expired / cancelled 才结案\n生命周期变化同步触发 waitGraph stateChange 通知支撑 SIGTTIN 冻表"]
    end

    subgraph HostAdapter["宿主自定义接入（HTTP / IM / 工单 / 任意外部通道）"]
      Consumer["实时监听 subscribe(replayPending) / onInteraction\n随时无损重拉 listPending() / get(id)"]
      Reply["幂等提交回复 resolve(id, payload)"]
    end

    AskTool & AppGate -- "1. 写入 pending 记录并异步 await\n(0 业务槽位占用)" --> Queue
    Queue -- "2a. 非破坏性通知或重复拉取" --> Consumer
    Reply -- "2b. 确认落盘转为 resolved" --> Queue
    Queue -- "3. 正常回执 或 到期默认降级回执" --> AskTool & AppGate
```

### 20.2.1 待回复交互单（`InteractionRequest`）持久化结构

每条交互请求在产生时单行原子写入 `journal.jsonl`（逻辑键 `interaction:<interactionId>`）：

```ts
export interface InteractionRequest<TPayload = unknown, TResolution = unknown> {
  readonly interactionId: string;
  readonly sessionId: string;
  readonly conversationId: string;        // 发起请求的对话 ID（根对话或子对话）
  readonly turnId: string;
  readonly callRef: string;               // 关联的工具调用标识
  readonly kind: 'ask_user' | 'tool_approval' | string;
  readonly payload: TPayload;
  readonly createdAt: string;
  readonly expiresAt: string;             // 必填有限截止时间：createdAt + timeoutMs
  readonly timeoutBehavior: InteractionTimeoutBehavior;
  readonly status: 'pending' | 'resolved' | 'expired' | 'cancelled';
  readonly resolution?: TResolution;      // 仅在 status !== 'pending' 时存在
}
```

### 20.2.2 非破坏驻留、重放与幂等 `resolve`

1. **推送与读取零销毁**：`onInteraction`、`interactions.subscribe()`、`interactions.listPending()` 与 `interactions.get(id)` 均为纯只读状态投影，不会消费或移除 `'pending'` 记录。
2. **重连首帧自动重放**：`interactions.subscribe({ replayPending: true })`（默认开启）建流首帧推送当前全部 `'pending'` 记录，断线重连零遗漏。
3. **唯一结案条件、关闭屏障与幂等回复（`interactions.resolve`）**：
   - 仅在 `resolve()` 原子落盘（转为 `'resolved'`）、到期超时降级（转为 `'expired'`）或所属对话取消/终结（转为 `'cancelled'`）后才离开待回复队列；
   - 对已 `'resolved'` 记录提交语义等价载荷幂等返回原记录；提交冲突载荷，或对已 `'expired'`/`'cancelled'` 记录调用 `resolve` 统一返回 **`409 interaction-already-settled`**；若目标对话已 `'closed'` 或正处于 `closingConversations` 内存关闭屏障中，返回 **`409 conversation-closed`**。

## 20.3 对话级询问开关与构建在通道之上的内置工具

### 20.3.1 对话级询问权限配置、单调性上限与同源装配（`allowAskUser`）

```ts
export interface HumanInteractionConfig {
  /** 是否允许该对话主动向用户发起询问；缺省 false，也是运行期 Directive 可设的上限 */
  readonly allowAskUser?: boolean;
  readonly askTimeoutMs?: number;
  readonly onAskTimeout?: 'return_timeout_notice' | 'fail_tool';
  readonly approvalTimeoutMs?: number;
  readonly onApprovalTimeout?: 'deny_and_fail';
}
```

- **同源装配不变量**：`allowAskUser === true` 时同源挂载内置工具 `ask_user` 与第 4a 层提问指引；为 `false` 或省略时零 Schema 零提示词泄漏。
- **单调性上限守卫**：当对话所属 `Profile.humanInteraction.allowAskUser` 未开启为 `true` 时，运行期尝试通过 `Directive` 将 `allowAskUser` 设为 `true` 在联合预检阶段立即以 **`400 invalid-directive`** 拒绝且零副作用。

### 20.3.2 内置机制一：`ask_user` 系统工具

`ask_user` 归入 `SuspendWait` 0 业务槽位旁路轨（等待期间不占 `1..N` 业务并发槽，也不占模型并发信号量），支持纯文本提问、单选/多选候选及可选结构化 `responseSchema`；等待期间外部 `postToInbox()` 投递的消息仅安全入箱绝不强行取消挂起的 `ask_user` 单。

### 20.3.3 内置机制二：`tool_approval` 释放并发槽位审批门

领域工具配置 `approvalPolicy`（`'never' | 'always' | evaluateApproval(args, ctx)`）触发审批时：
1. 在写入 `dispatchStarted` 之前持久化 `kind: 'tool_approval'` 待回复记录并**立即释放 `ConcurrentPool` 执行槽位**，保证同批其他无需审批的只读工具继续并发推进；
2. 宿主回填 `{ approved: true }` 后，执行 3 点执行前复检（核验工具仍在有效池且未中途禁用/改定义）再落盘 `dispatchStarted: true` 并派发宿主 `execute()`；
3. 宿主回填 `{ approved: false, reason? }` 时跳过外部执行，直接返回 `isError: true` 的拒绝回执给 LLM。

## 20.4 防永久阻塞：强制有限超时、`SIGTTIN` 联动与崩溃恢复

| 内置交互类型 (`kind`) | 缺省超时窗口 | 默认超时行为 (`timeoutBehavior`) | 模型收到的 `role: 'tool'` 回执与流转 |
|---|---|---|---|
| **`ask_user`** | 可配置（有限正整数，禁止无限期） | **`return_timeout_notice`** | 落盘 `'expired'` 并生成普通结构化回执通知“用户在超时窗口内未回复”，由模型基于合理默认假设继续推进或优雅收束本轮 |
| **`tool_approval`** | 可配置（有限正整数，禁止无限期） | **`deny_and_fail`（Fail-Closed）** | 落盘 `'expired'`，严禁执行宿主 `execute()`，返回 `isError: true` 审批超时失败回执驱动模型调整方案 |

### 看门狗协同、POSIX `SIGTTIN` 传递冻表与崩溃恢复一致性

1. **单轮时钟冻结与 POSIX `SIGTTIN` 双向唤醒**：对话等待自身未过期 HITL 记录期间暂停累计 `turnDurationMs`；同时，三语言在 `interaction:*` 创建、解决、过期或取消时均同步触发 `waitGraph` / `stateChange` 通知，使上游处于 `CompletionGate` Step ② 的委派方在全部未结案子委派均处于 HITL 阻塞态时精准触发 POSIX `SIGTTIN` 冻结/解冻自身 `turnDurationMs` 时钟。
2. **取消与子树终结联动**：目标对话收到 `cancel`、带 `cancelRunningTools: true` 的 `interrupt` 或 `terminate()` / `conversation_terminate` 时，关联（或整棵子树内）全部 `'pending'` 交互单在同一原子收口事务内标为 `'cancelled'`。
3. **崩溃重启 `recover()` 零丢单与实现漂移停泊**：
   - 阶段一将 `now >= expiresAt` 的 `'pending'` 记录确定性结算为 `'expired'` 并补齐超时回执；
   - 阶段二在 `compatible === true` 时按剩余 `expiresAt - now` 重新挂载倒计时并保留于 `listPending()`；若重启后 `compatible === false` 且存在存活 `'pending'` HITL，对话被停泊为 `Paused(implementation-drift)` 并同步按 `WUNTRACED` 结案其承接的 `running`/`queued` 委派。
