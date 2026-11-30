# 20. 统一 HITL 交互通道与内置人机工具规范

> **架构状态说明**：本章定义 Solaris Agent 面向人机回环（Human-in-the-Loop, HITL）场景的底层通信原语——**统一外部交互通道（`InteractionChannel`）**，涵盖其**非阅后即焚的持久化待回复队列语义**、构建在该通道之上的多种内置交互机制（按对话开关装配的 `ask_user` 询问工具、领域工具权限审批 `tool_approval` 等），以及防永久阻塞的默认超时回退机制。

## 20.1 设计定位与核心原则

作为嵌入式运行时 SDK，Solaris Agent **完全不感知、也不绑定任何具体的外部通知与审批形态**——业务方究竟是对接 HTTP/SSE 网页交互、Slack/飞书/企微卡片、CLI 终端、邮件工单，还是外部业务系统，完全由宿主层自行决定。

SDK 在 HITL 领域严格聚焦做好两件事：

1. **提供一条可配置、统一、非阅后即焚的“持久化待回复消息队列”通道（`InteractionChannel`）**：会话注册表中的**任意 `Conversation`**（主对话或允许发起询问的子对话）均可通过该通道挂入一条结构化待回复消息并零槽位 `await` 结果；宿主可自由配置监听推送或主动拉取。**与阅后即焚的消息队列（DMQ `pop`）截然不同，只要业务侧尚未成功完成回复落盘（且未超时或取消），该条待回复消息始终持久保留在队列中**，彻底杜绝因网络闪断、前端刷新或网关异常导致交互消息发出去就丢失的问题。
2. **在同一通道之上实现多种内置人机工具与门控**：包括向用户主动提问的内置运行时工具 **`ask_user`**（按对话级配置决定是否允许向用户发起询问，从而同源控制该工具与提示词的装配）以及拦截高敏操作的**工具权限审批门（`tool_approval`）**，并为每类机制配备强制的**有限超时与默认回退行为**，杜绝对话永久阻塞。

## 20.2 `InteractionChannel`：非阅后即焚的持久化待回复队列协议

```mermaid
flowchart LR
    subgraph ConvLayer["任意 Conversation 实例"]
      AskTool["内置工具 ask_user\n(按 allowAskUser 开关装配)"]
      AppGate["工具执行门 tool_approval\n(按工具 approvalPolicy 触发)"]
    end

    subgraph Channel["Session.interactions 持久化待回复队列 (SessionJournal 落盘)"]
      Queue["待回复集合 interaction:<id> (status = 'pending')\n推送与读取均不销毁记录 · 仅成功 resolve / 超时 / 取消才结项"]
    end

    subgraph HostAdapter["宿主自定义接入（HTTP / IM / 工单 / 任意外部通道）"]
      Consumer["实时监听 subscribe(replayPending) / onInteraction\n随时无损重拉 listPending() / get(id)"]
      Reply["幂等提交回复 resolve(id, payload)"]
    end

    AskTool & AppGate -- "1. 写入 pending 记录并异步 await\n(0 业务槽位占用)" --> Queue
    Queue -- "2a. 非破坏性通知或重复拉取\n(网络失败可无限次重读)" --> Consumer
    Reply -- "2b. 回复确认落盘后才转为 resolved" --> Queue
    Queue -- "3. 正常回执 或 到期触发默认超时回执" --> AskTool & AppGate
```

### 20.2.1 待回复交互单（`InteractionRequest`）持久化结构

每条交互请求在产生时单行原子写入 `main.jsonl`（逻辑键 `interaction:<interactionId>`）：

```ts
export interface InteractionRequest<TPayload = unknown, TResolution = unknown> {
  readonly interactionId: string;
  readonly sessionId: string;
  /** 发起请求的对话 ID（支持主对话或任意开启权限的子对话，供宿主区分来源与展示） */
  readonly conversationId: string;
  readonly turnId: string;
  readonly callRef: string;               // 关联的工具调用标识
  readonly kind: 'ask_user' | 'tool_approval' | string;
  readonly payload: TPayload;             // 结构化请求内容（问题与候选选项 / 待审批工具与参数摘要）
  readonly createdAt: number;
  readonly expiresAt: number;             // 必填有限截止时间戳：createdAt + timeoutMs
  readonly timeoutBehavior: InteractionTimeoutBehavior;
  readonly status: 'pending' | 'resolved' | 'timed_out' | 'cancelled';
  readonly resolution?: TResolution;      // 结算结果（仅在 status !== 'pending' 时存在）
}
```

### 20.2.2 核心持久驻留与防丢信保证（严禁阅后即焚）

`InteractionChannel` 严格按**状态驻留表**而非“消费即出队”工作，确保外部网络或业务异常下的绝对可靠性：

1. **推送与读取零销毁（Non-Destructive Read）**：
   - 触发宿主的 `onInteraction` 通知回调、通过 `interactions.subscribe()` 推送事件，或者业务方调用 `interactions.listPending()` / `interactions.get(id)` 读取，**均属于纯只读操作，绝不会把消息从待回复队列中移除或隐藏**。
   - 若业务服务在拿到通知并转发给前端或 IM 机器人时遇到网络超时、客户端断线刷新、或业务侧处理报错未能调用 `resolve()`，该消息始终保持 `status === 'pending'` 留在队列中，业务方随时重拉即可原样获取。
2. **重连首帧自动重放未决集合（Pending Snapshot Replay）**：
   - 宿主调用 `session.interactions.subscribe({ replayPending: true })`（默认开启）建流时，通道首帧自动推送当前所有仍处于 `pending` 状态的待回复消息快照，随后持续推送新增与状态变更事件；断线重连无需担心错过断流期间产生的提问或审批单。
3. **唯一结项条件与幂等回复提交（`interactions.resolve`）**：
   - 一条消息仅在以下三种事件**成功写入 `SessionJournal`** 后才退出 `pending` 待回复队列：① 宿主调用 `interactions.resolve(interactionId, payload)` 成功落盘（转为 `resolved`）；② 到达 `expiresAt` 触发默认超时策略落盘（转为 `timed_out`）；③ 所属轮次被显式取消或抢占落盘（转为 `cancelled`）。
   - **回复重试幂等**：若业务方已发出 `resolve(interactionId, payload)` 且 SDK 已成功落盘，但返回给业务方的成功回执因网络抖动丢失，业务方使用相同 `interactionId` 与相同载荷再次重试 `resolve` 时，SDK 直接幂等返回已采纳的成功状态（若重复提交携带互斥的不同载荷则返回 `409 interaction-already-resolved`；若该单此前已超时或取消则返回 `409 interaction-already-closed`）。

## 20.3 对话级询问开关与构建在通道之上的内置工具

### 20.3.1 对话级询问权限配置与同源装配（`allowAskUser`）

并非所有对话都应当直接向人类用户发起询问（例如后台取证子对话往往只需向父对话汇报，而主对话或被切至前台的专家对话则需要直接向用户澄清条件）。`Profile`（及 `createConversation` / `Directive` 运行期绑定）提供对话级交互开关：

```ts
export interface HumanInteractionConfig {
  /** 是否允许该对话主动向用户发起询问；缺省为 false（交互主 Profile 可显式设为 true） */
  readonly allowAskUser?: boolean;
  /** ask_user 等待超时毫秒数（缺省继承全局默认，如 300_000ms）及超时行为 */
  readonly askTimeoutMs?: number;
  readonly onAskTimeout?: 'return_timeout_notice' | 'fail_tool';
  /** 工具权限审批等待超时毫秒数（缺省继承全局默认，如 300_000ms）及超时行为 */
  readonly approvalTimeoutMs?: number;
  readonly onApprovalTimeout?: 'deny_and_fail';
}
```

**工具与提示词同源装配不变量**：
- 当对话的 `allowAskUser === true` 时：运行时自动向该对话装配内置运行时工具 **`ask_user`** 的 JSON Schema，并在上下文组装管线的**第 4a 层（内置运行时工具提示词层）**注入提问准则（要求仅在缺失关键外部决策条件时提问、合并问题一次发出）。
- 当 `allowAskUser` 为 `false` 或未开启时：**既不挂载 `ask_user` 工具 Schema，也不注入任何提问相关提示词**（零额外 Token 开销；若模型幻觉输出同名调用，直接在执行门按未启用工具拦截）。

### 20.3.2 内置机制一：`ask_user` 系统工具（主动询问与选项/结构化采集）

挂载后的 `ask_user` 支持纯文本提问、单选/多选候选及结构化表单采集：

```ts
export interface AskUserArguments {
  readonly question: string;
  readonly options?: readonly {
    readonly id: string;
    readonly label: string;
    readonly description?: string;
  }[];
  readonly multiSelect?: boolean;
  readonly responseSchema?: JsonSchema;
}
```

- **零槽位旁路挂起**：`ask_user` 在 `ToolScheduler` 中归入 **`SuspendWait`（挂起等待轨）**。等待用户回复期间**占用 `0` 个业务并发槽位**（同批次声明的其他后台查询工具继续全速并发运行），且**占用 `0` 个模型并发信号量**。
- **回复唤醒**：宿主调用 `interactions.resolve(id, { answer, selectedOptionIds? })` 落盘后，`ask_user` 立即生成配对 `role: 'tool'` 回执写入对话上下文，经 `PairReceipts -> BoundaryCommit` 唤醒模型继续推理。

### 20.3.3 内置机制二：`tool_approval` 工具权限审批门

当任何领域业务工具配置了 `approvalPolicy: 'always'` 或动态判定函数 `evaluateApproval(preparedArgs, ctx)` 返回 `{ status: 'require_approval', summary, metadata? }` 时：

1. 工具执行门在写入 `dispatchStarted` 之前，自动向同一个 `InteractionChannel` 写入一条 `kind: 'tool_approval'` 待回复记录（`payload` 含 `toolName`、脱敏参数摘要 `argsPreview` 与审批原因 `summary`），同时**立即释放占用的 `ConcurrentPool` 业务队列槽位**并异步 `await` 通道结果；
2. 宿主回填 `{ approved: true }`：重新获取执行槽位，持久化 `dispatchStarted: true` 并执行宿主 `tool.execute()`，对模型透明返回工具真实结果；
3. 宿主回填 `{ approved: false, reason? }`：跳过外部 `execute()`，直接向模型返回 `isError: true` 的拒绝回执 `{ error: 'approval_denied', reason }`。

### 20.3.4 统一通道原语的可扩展性

SDK 内部提供统一的底层挂起原语 `requestInteraction(ctx, spec)`。后续扩展其他内置人机工具（如变更计划确认 `confirm_plan`）或受控自定义交互工具时，直接复用同一套待回复驻留、幂等 `resolve`、超时回退与崩溃恢复管道。

## 20.4 防永久阻塞：强制有限超时与默认回退语义

为彻底避免外部无人应答或业务系统长时间故障导致对话永久僵死，**每条进入 `InteractionChannel` 的待回复记录都必须绑定有限超时时间 `timeoutMs` 与确定性的默认超时回退动作**：

| 内置交互类型 (`kind`) | 缺省超时窗口 | 默认超时行为 (`timeoutBehavior`) | 模型收到的 `role: 'tool'` 回执内容与后续流转 |
|---|---|---|---|
| **`ask_user`**（向用户发起提问） | 可配置（默认 `300s`，禁止无限期） | **`return_timeout_notice`（返回超时未回复通知）** | **不抛致命异常中断本轮**；自动落盘 `timed_out` 并生成结构化普通回执：`{"status":"timed_out","answered":false,"message":"User did not respond within the timeout window."}` 交给 LLM，由模型采用合理默认假设继续推进或输出阶段总结回到 `Idle` |
| **`tool_approval`**（工具执行权限审批） | 可配置（默认 `300s`，禁止无限期） | **`deny_and_fail`（默认拒绝并调用失败）** | **严禁超时自动放行工具执行**！自动落盘 `timed_out`，跳过宿主 `execute()`，将该次工具调用标记为失败并返回 `isError: true` 的错误回执：`{"error":"approval_timed_out","message":"Tool call failed: user approval timed out."}`，让 LLM 知晓该操作未执行并调整计划 |

### 看门狗协同、抢占联动与崩溃恢复一致性

1. **单轮计算看门狗豁免**：对话在 `InteractionChannel` 等待未过期的 `pending` 记录期间，暂停累计单轮纯计算时长（`turnDurationMs`），由交互单自身的 `expiresAt` 严格计时兜底。
2. **抢占与取消联动**：若等待期间宿主向该对话发送了 `interrupt` 或 `cancel`，关联的 `pending` 记录在同一提交批次原子更新为 `cancelled` 并向通道发出取消通知。
3. **崩溃重启 `recover()` 零丢单与到期收敛**：
   - 在 `recover()` 第一阶段扫描所有 `status === 'pending'` 记录：凡已满足 `now >= expiresAt` 的记录，直接按固化的默认超时策略落盘为 `timed_out` 并补齐超时回执；
   - 在 `recover()` 第二阶段，所有尚未过期的 `pending` 记录完整保留在待回复队列中并按剩余时长 `expiresAt - now` 恢复倒计时，业务方重连后调用 `listPending()` 或 `subscribe()` 即可继续处理并回复。
