# ReAct Harness：Turn、Step、Attempt 的严格边界与安全契约

基于 DeepSeek Harness 源码与生命周期实现 · 校验 Commit [8bd0733](https://github.com/deepseek-ai/deepseek-harness/commit/8bd073392eef6f54e921a093b95076248eb08cbb?utm_source=chatgpt.com) · 2026 年 11 月 3 日

## 一、首先明确：Turn、Step 到底是什么边界？

Turn 是一次连续执行的所有权和终止边界；Step 是一次模型决策及其工具执行的结算边界；Attempt 是一次模型请求尝试；Tool Call 是实际副作用的执行边界。

它们不是简单的四层计数器，而是分别解决四种不同的一致性问题。

| 层级        | 边界本质            | 内部允许什么                           | 越过边界时必须保证什么                 |
| --------- | --------------- | -------------------------------- | --------------------------- |
| Turn      | 执行所有权、取消与终止     | 多个顺序 Step                        | 旧 Turn 不再生成新的模型决策或启动从属于它的工具 |
| Step      | 模型决策、工具结果与上下文结算 | 多个 Attempt、一个成功模型响应及其 Tool Batch | 上一 Step 的模型调用与工具结果已经合法结算    |
| Attempt   | 单次模型请求与流式输出     | Token Streaming、推理内容、工具调用生成      | 流输出已经成功提交、失败结算或明确放弃         |
| Tool Call | 单个工具执行及副作用      | 异步 I/O、审批、工具内部子操作                | 有明确结果状态；不能把取消误认为外部副作用已回滚    |
| Session   | 历史一致性与持久化       | 多个 Turn 和可重建的状态                  | 单写者有序提交、事件顺序与历史投影一致         |

还有一个非常重要的上级概念：

Task / Goal 不等于 Turn。

例如“完成一个项目的架构改造”是 Task；这个任务可以有多个用户交互 Turn，可以委派多个 Subagent，也可能在主 Agent 的一个 Turn 结束后继续由后台 Agent 执行。

如果把 Task、Turn、Step 混成一个概念，之后几乎必然遇到并行任务归属混乱、取消传播不清晰以及后台结果丢失等问题。

### 1.1 一张图看清各级边界

嵌套边界示意。多个工具可以在同一 Step 内并行；两个 Step 在同一 Agent 的当前 Turn 中依次执行。

这里有一个容易忽略的细节：

一次成功的模型调用可能同时产生自然语言和多个 Tool Call。这些内容与所有对应 Tool Result 都属于同一个 Step。

工具完成之后重新调用模型，才进入下一个 Step。

因此，Step 不能定义成“每次模型输出”或者“每次工具调用”。更准确的定义是：

> Step = 一次被接纳的模型决策周期，包含请求准备、模型尝试、成功响应、该响应生成的工具批次执行，以及结算。

## 二、Turn：最重要的执行所有权边界

### 2.1 Turn 的精确定义

Turn 是一个 Agent 针对一次已接纳输入持续推进的执行区间，其范围包括：

- 初次输入认领与预处理。
- 零个或多个 Step。
- 在 Step 边界接纳新 Steering。
- 工具调用、等待、错误恢复和取消收敛。
- 最终的 `turn/end` 事件。

它不一定是一条用户消息。

例如：

```
User A: 请分析这个项目
          │
          ▼
Turn 10
  Step 1: 读取代码
  Step 2: 分析依赖
               ↑
User B: 请特别关注并发安全
       steer()
               │
  Step 3: 接纳 B、重新分析
  Step 4: 最终回答
          │
          ▼
turn/end(completed)
```

这里 A 和 B 虽然是两条用户消息，但都属于 Turn 10 的工作过程。

不过，A 和 B 的消息归属并不相同：A 是开启 Turn 的输入，B 是在 Turn 运行期间进入后续 Step 的输入。两者都应保留独立的 Message ID 和来源信息。

### 2.2 Turn 真正从哪里开始？

DeepSeek Harness 的顺序为：

```
Driver 被唤醒
    ↓
创建 Running Phase
    ↓
turn/start              ← Turn 正式打开
    ↓
Inbox.claim()
    ↓
Resolve Tools
    ↓
Assemble Prompt
    ↓
agent/pre-step
    ↓
接受 / 拒绝
    ↓
step/start              ← Step 才正式打开
```

关键源码：[agent.ts ](https://github.com/deepseek-ai/deepseek-harness/blob/8bd073392eef6f54e921a093b95076248eb08cbb/packages/core/agent-loop/src/agent.ts?utm_source=chatgpt.com#L326-L433)[`turn()`](https://github.com/deepseek-ai/deepseek-harness/blob/8bd073392eef6f54e921a093b95076248eb08cbb/packages/core/agent-loop/src/agent.ts?utm_source=chatgpt.com#L326-L433)

为什么 `turn/start` 在 `Inbox.claim()` 之前？

因为即使接下来发生输入拒绝、取消、消息被撤回，或者没有任何真正执行的 Step，系统仍然需要记录本次 Driver 已经打开过一次 Turn。

由此可得：

Turn 开始不等于消息已被接受，更不等于模型请求已经发送。

在最短路径中，一个 Turn 可以只有：

```
turn/start
turn/end(completed)
```

没有 `step/start`，没有 LLM 请求。

### 2.3 Turn 怎样结束？

当前源码中的主要终止类型：

| `turn/end.reason` | 含义                             |
| ----------------- | ------------------------------ |
| `completed`       | 正常完成                           |
| `aborted`         | 当前 Turn 收到取消并中止                |
| `blocked`         | Step 准入被拒绝                     |
| `error`           | 发生不能继续的错误                      |
| `max-tokens`      | 至少一个 Step 达到模型输出上限             |
| `interrupted`     | 崩溃后进行恢复时补上的终止状态                |
| `forked`          | Fork 时为子 Session 的未闭合历史补上的终止状态 |

前五种属于常规运行结果；`interrupted` 与 `forked` 用于历史修复和派生，不是普通 Driver 的实时终止动作。

[源码：Session ](https://github.com/deepseek-ai/deepseek-harness/blob/8bd073392eef6f54e921a093b95076248eb08cbb/packages/core/session/src/types.ts?utm_source=chatgpt.com#L205-L247)[`TurnEndReasonMap`](https://github.com/deepseek-ai/deepseek-harness/blob/8bd073392eef6f54e921a093b95076248eb08cbb/packages/core/session/src/types.ts?utm_source=chatgpt.com#L205-L247)

### 2.4 Turn 的安全边界

我认为 Turn 应当保证以下四个条件：

T1. 单一执行所有权

一个 Agent 的活动 Turn 只有一个 Driver 拥有推进权。可以并发执行工具和子任务，但不能存在两个同时推进同一个 Session 主推理链的 Driver。

T2. 完整的取消域

`cancel(turn)` 应使所有受该 Turn 控制的模型请求和工具执行收到取消信号。

但不应默认取消整个长期 Task 或所有独立 Subagent。子 Agent 的取消策略必须由独立的生命周期关系决定。

T3. 终止前完成归属工作结算

在正常的 Termination 路径上，当前 Step 的工具批次必须先收敛，才可以关闭 Turn。未开始的工具应得到明确的取消或未执行结果。

T4. 终止之后不得继续执行旧 Turn 的模型决策

一旦 `turn/end` 提交，旧 Turn 不再合法地启动新的 Step、模型请求或从属于它的工具调用。

异步回调即使随后到达，也不能重新打开已经关闭的 Turn。

这里的“收敛”并不等于所有外部副作用都撤销，也不等于操作系统进程必然已经死亡。它表示 Runtime 对该 Turn 所拥有的执行过程已经完成了规定的取消、等待和结果结算。

## 三、Step：真正的模型决策与结算边界

相比 Turn，Step 的边界更精细，也更重要。它解决的问题是：一次模型推理能观察哪些事实，它发起的工具操作归谁负责，以及什么条件下允许模型继续下一次推理。

### 3.1 Step 的完整生命周期

根据 DeepSeek Harness 当前 `agent.ts` 实现，Step 实际分为六个阶段。

1. Propose — 提议执行

   从 Inbox 认领待处理消息，解析工具集合，组装 Prompt，并调用 `agent/pre-step`。此时 Step 还没有正式打开，新的用户消息也尚未进入模型历史。
2. Open — 打开 Step

   写入 `step/start {turn, step}`。从此，这个 Step 的请求尝试、Assistant 输出和工具执行开始具有明确的执行归属。
3. Admit — 准入模型上下文

   调用 `agent/request` 和 `prepareCall()`；只有准备成功、取消检查通过，才将接受的 System/User 消息写入模型可见历史，构造冻结的 Request。
4. Reason — 模型推理

   调用模型，接收流式内容。失败时可在同一 Step 内进行 Retry；成功时将完整的 `assistant/message` 提交。
5. Act / Settle — 工具执行与结算

   模型产生的 Tool Call 在当前 Step 中执行。多个安全工具可并行，但结果需要按照调用顺序提交。工具完成后，Step 才具备正常关闭的条件。
6. Close — 关闭 Step

   写入 `step/end`，释放本 Step 的工具准入集合。Driver 随后决定继续下一个 Step，还是关闭 Turn。

[源码：agent.ts — preStep / turn / step](https://github.com/deepseek-ai/deepseek-harness/blob/8bd073392eef6f54e921a093b95076248eb08cbb/packages/core/agent-loop/src/agent.ts?utm_source=chatgpt.com#L283-L611)

### 3.2 Step 有两个不同的准入点

这是 DeepSeek Harness 相当严谨的设计细节。

第一个准入点：是否允许打开 Step。

```
const decision = await preStep(...)

if (decision.kind === 'reject') {
  // 当前 Turn 被阻止
  return
}

session.append('step/start', { turn, step })
```

第二个准入点：是否允许提交本 Step 的模型输入。

```
const prepared = await prepareRequest(...)

signal.throwIfAborted()

// Commit system messages
// Commit accepted user messages
// Build frozen request
// Start LLM
```

两个准入点的区别：

| 发生位置               | 已有 `step/start` | 用户输入已进入历史 | 是否发送模型请求 |
| ------------------ | --------------- | --------- | -------- |
| `preStep` 被拒绝      | 否               | 否         | 否        |
| `prepareCall` 阶段取消 | 是               | 否         | 否        |
| 上下文提交成功，模型尚未返回     | 是               | 是         | 已开始或准备开始 |
| Assistant 输出已经提交   | 是               | 是         | 是        |
| Tool Batch 执行中     | 是               | 是         | 是，等待工具结算 |

这里必须特别强调：Inbox Claim 是从待处理队列认领消息，不等同于 History Commit。

如果消息已经被 Claim，但 `prepareCall()` 被取消，DeepSeek Harness 并不会自动把这个消息恢复到 Inbox。它可能成为一次已认领但未进入模型历史的输入。

如果你设计自己的 Harness，希望做到“任务被中断时用户消息绝不丢失”，那么需要在 Admission 中补充消息恢复或明确的 Dropped/Rejected 状态，而不能仅靠 `keepInbox: true`。

### 3.3 Step 的安全不变量

我建议明确写入架构契约：

S1. Context Snapshot

一次 Attempt 的模型请求输入必须是稳定快照。模型请求发出后，新消息不能修改该请求内已经冻结的上下文。

S2. Decision Before Action

当前 Step 的成功 Assistant 消息必须先于它的工具调用被提交。工具必须与实际生成它的决策关联。

S3. Ordered Result Settlement

并行工具可以乱序完成，但是模型可见的结果必须按规定顺序结算。

S4. No Unanswered Tool Calls

Step 关闭前，已接受的 Assistant Tool Call 必须有结果，或者有明确的合成错误结果；不能让后续模型请求看到悬空 Tool Call。

S5. Controlled Continuation

只有当前 Step 完成结算，才能开始同一 Agent 的下一 Step。

其中 S4 特别重要。它保障的是模型协议历史完整性，而不是保证外部工具一定成功执行。

## 四、Attempt：为什么不能把一次 LLM Request 当成一个 Step？

因为模型请求存在 Retry，而 Retry 并不意味着模型已经做出新一轮有意义的决策。

例如：

```
Turn 8
  Step 3
    Attempt 1
      → LLM API
      → 网络失败
      → assistant/attempt

    Attempt 2
      → LLM API
      → Context Length Error
      → Compaction / Retry

    Attempt 3
      → LLM API
      → 成功输出 Tool Call A、B
      → assistant/message

    Tool Batch
      → Tool A
      → Tool B

  step/end
```

上面仍然是同一个 Step。

### 4.1 Retry 的归属

Retry 必须保留以下关系：

```
stepId = 3

attemptId = 1 → failed
attemptId = 2 → failed
attemptId = 3 → committed
```

实际代码中，每次 Attempt 有独立的流式 Attempt ID，用于关联 `start / chunk / end`。

失败但没有形成模型可见消息时，持久化 `assistant/attempt`；成功才形成 `assistant/message`。

[源码：assistant-stream.ts](https://github.com/deepseek-ai/deepseek-harness/blob/8bd073392eef6f54e921a093b95076248eb08cbb/packages/core/agent-loop/src/assistant-stream.ts?utm_source=chatgpt.com)

### 4.2 Retry 时哪些东西允许变化？

这里有一个值得单独定义的边界。

| 对象               | 同 Step Retry 中的规则    |
| ---------------- | -------------------- |
| Step ID          | 不变                   |
| 已接纳的原始用户输入       | 不重新认领、不重复追加          |
| 模型选择             | 当前 Step 内固定          |
| 本次 Step 的工具集合    | 保留已绑定的工具准入           |
| Retry Attempt ID | 必须变化                 |
| 已失败的 Attempt 记录  | 保留                   |
| Context          | 可以经过受控压缩或重建          |
| 已提交的外部工具副作用      | 不能因为模型 Retry 就自动重新执行 |

DeepSeek Harness 的重试不会重新执行 `preStep`，也不会重复提交第一次接纳的用户输入。

需要注意，Context 不是简单地永远逐字节不变。系统可能在失败恢复过程中执行 Compaction，改变可见历史。

因此应区分：

- Step Admission Snapshot：本 Step 被接受时的输入集合和能力配置。
- Attempt Request Snapshot：当前这一次模型请求实际发送的完整上下文。

后者可以在受控恢复之后改变，而前者的逻辑输入身份应当保持稳定。

### 4.3 Retry 不等于新一轮 Reasoning

这个判断对监控、Token 统计和性能优化非常重要。

一次 Step 有三个 Attempt，意味着模型服务失败或重试三次，并不意味着 Agent 进行了三轮逻辑决策。

因此：

\\[ \text{Step Count} \neq \text{LLM Request Count} \\]

这也是为什么日志系统需要同时记录 `stepId` 和 `attemptId`。

## 五、哪些事件可以归因到某个 Turn 或 Step？

这是你提出的问题中最核心的一点。

我建议把归因分成三种，不要只用时间范围判断。

执行归属（Execution Ownership）：是谁创建并负责这项执行？

因果归属（Causal Attribution）：这项结果由哪个输入、模型决策或工具调用触发？

历史归属（History Membership）：这项事实已经提交到哪个 Session，能否被之后的模型观察？

这三者不是同一个概念。

### 5.1 各类事件应该归属哪里？

| 事件                  | 归属边界                        | 关键判断                     |
| ------------------- | --------------------------- | ------------------------ |
| `turn/start`        | Turn                        | 创建该 Turn                 |
| Inbox 插入消息          | Session / Inbox             | 尚不属于任何已打开 Step           |
| Inbox Claim         | Turn                        | 消息被本 Turn 认领，但尚未正式进入模型历史 |
| `step/start`        | Step                        | 打开决策执行区间                 |
| `user/message`      | Step 的历史准入                  | 消息正式进入模型可见上下文            |
| `assistant/attempt` | Attempt / Step              | 模型尝试未产生成功的可见响应           |
| `assistant/message` | Step                        | 模型决策结果                   |
| `tool/call`         | Tool Call / Step            | 本 Step 发起的工具操作           |
| `tool/result`       | Tool Call / Step            | 本 Step 的工具结算             |
| `step/end`          | Step                        | 决策与工具批次结算结束              |
| `turn/end`          | Turn                        | 当前执行过程终止                 |
| Subagent 完成通知       | Child Activation / 目标 Inbox | 不自动属于父 Agent 原来的 Step    |

这里有一个实际代码上的注意事项：

DeepSeek Harness 的 `assistant/message`、`assistant/attempt`、`tool/call`、`tool/result` 明确携带 `turn` 和 `step` 字段。

但 `user/message` 本身不直接携带这两个字段，`request/header` 也没有直接携带。它们的历史归属需要结合事件顺序、Step 边界和消息身份进行重建。

因此如果你打算重新设计事件 Schema，建议统一定义可选的归因标识，而不是依赖事后扫描时间戳推测。

### 5.2 推荐统一的执行归因结构

```

interface ExecutionOrigin {
  // 持久化会话
  sessionId: string

  // 逻辑业务目标，可跨多个 Turn
  taskId?: string

  // 执行边界
  turnId?: number
  stepId?: number
  attemptId?: string
  toolCallId?: string

  // 跨 Agent 关系
  activationId?: string
  parentCallId?: string
  parentSessionId?: string

  // 因果来源
  causedByMessageId?: string
  causedByEventSeq?: number

  // 防止过期执行者提交
  executionEpoch?: number
}

```

不要求每个事件都填满全部字段。

例如：

```
User Message Queued:
  sessionId = S1
  messageId = M10
  turnId = undefined

Tool Call:
  sessionId = S1
  turnId = 5
  stepId = 2
  toolCallId = C7

Subagent Started:
  sessionId = S2
  activationId = A3
  parentSessionId = S1
  parentCallId = C7
```

其中 `executionEpoch` 是我建议增加的防陈旧写入机制，不是当前 Harness 统一使用的事件字段。

### 5.3 不要把“时间上发生在 Turn 内”当成“属于 Turn”

例如：

```
Turn 10 正在运行
   │
   ├── Tool A 开始
   │
   ├── 用户发送消息 B
   │      └── next-turn 队列
   │
   ├── Tool A 完成
   │
   └── turn/end
```

消息 B 在 Turn 10 运行期间到达，但 B 不属于 Turn 10 的模型决策。

它只属于 Session 的 Inbox，直到被某个后续 Turn 正式认领和接受。

反过来，某个由 Turn 10 启动的后台任务，可能在 Turn 11 运行时才完成。

该任务的执行来源仍然是 Turn 10，但其最终通知可能要在 Turn 11 或更晚的 Turn 中进入模型上下文。

执行归因必须跟随创建关系，模型可见性必须跟随实际准入边界。

## 六、最棘手的情况：异步结果跨越 Turn / Step 边界

现在考虑以下场景。

```
Turn 10
  Step 2
    Parent Agent
      │
      └── Spawn Subagent A
             │
             ├── LLM Step 1
             ├── LLM Step 2
             └── 长时间执行中

  Step 3
    Parent Agent 继续其他工作

turn/end(completed)

Turn 11
  处理用户新请求

此时 Subagent A 完成
```

这个结果能不能算作 Turn 10 的结果？

答案必须分开判断。

| 归属类型               | 结论                     |
| ------------------ | ---------------------- |
| Subagent 创建来源      | Turn 10 / Step 2       |
| Subagent 自己的执行历史   | Subagent A 的独立 Session |
| 最终结果的到达时间          | Turn 11 期间             |
| 是否能修改已关闭的 Step 2   | 不允许                    |
| 是否能作为 Turn 11 的新输入 | 可以，经正式消息投递和准入          |

### 6.1 正确的异步返回语义

建议运行时执行以下过程：

Parent InboxSession HistorySubagentParent AgentParent InboxSession HistorySubagentParent Agent#chatgpt-mermaid-\_r_1d4\_{font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";font-size:16px;fill:rgb(237, 237, 237);}@keyframes edge-animation-frame{from{stroke-dashoffset:0;}}@keyframes dash{to{stroke-dashoffset:0;}}#chatgpt-mermaid-\_r_1d4\_ .edge-animation-slow{stroke-dasharray:9,5!important;stroke-dashoffset:900;animation:dash 50s linear infinite;stroke-linecap:round;}#chatgpt-mermaid-\_r_1d4\_ .edge-animation-fast{stroke-dasharray:9,5!important;stroke-dashoffset:900;animation:dash 20s linear infinite;stroke-linecap:round;}#chatgpt-mermaid-\_r_1d4\_ .error-icon{fill:rgb(48, 48, 48);}#chatgpt-mermaid-\_r_1d4\_ .error-text{fill:rgb(237, 237, 237);stroke:rgb(237, 237, 237);}#chatgpt-mermaid-\_r_1d4\_ .edge-thickness-normal{stroke-width:1px;}#chatgpt-mermaid-\_r_1d4\_ .edge-thickness-thick{stroke-width:3.5px;}#chatgpt-mermaid-\_r_1d4\_ .edge-pattern-solid{stroke-dasharray:0;}#chatgpt-mermaid-\_r_1d4\_ .edge-thickness-invisible{stroke-width:0;fill:none;}#chatgpt-mermaid-\_r_1d4\_ .edge-pattern-dashed{stroke-dasharray:3;}#chatgpt-mermaid-\_r_1d4\_ .edge-pattern-dotted{stroke-dasharray:2;}#chatgpt-mermaid-\_r_1d4\_ .marker{fill:rgb(175, 175, 175);stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_1d4\_ .marker.cross{stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_1d4\_ svg{font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";font-size:16px;}#chatgpt-mermaid-\_r_1d4\_ p{margin:0;}#chatgpt-mermaid-\_r_1d4\_ .actor{stroke:rgb(31, 78, 148);fill:rgb(19, 33, 54);stroke-width:1;}#chatgpt-mermaid-\_r_1d4\_ rect.actor.outer-path[data-look="neo"]{filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_1d4\_ rect.note[data-look="neo"]{stroke:rgb(58, 132, 63);fill:rgb(48, 48, 48);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_1d4\_ text.actor>tspan{fill:rgb(237, 237, 237);stroke:none;}#chatgpt-mermaid-\_r_1d4\_ .actor-line{stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_1d4\_ .innerArc{stroke-width:1.5;stroke-dasharray:none;}#chatgpt-mermaid-\_r_1d4\_ .messageLine0{stroke-width:1.5;stroke-dasharray:none;stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_1d4\_ .messageLine1{stroke-width:1.5;stroke-dasharray:2,2;stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_1d4\_ [id$="-arrowhead"] path{fill:rgb(175, 175, 175);stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_1d4\_ .sequenceNumber{fill:#505050;}#chatgpt-mermaid-\_r_1d4\_ [id$="-sequencenumber"]{fill:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_1d4\_ [id$="-crosshead"] path{fill:rgb(175, 175, 175);stroke:rgb(175, 175, 175);}#chatgpt-mermaid-\_r_1d4\_ .messageText{fill:rgb(237, 237, 237);stroke:none;}#chatgpt-mermaid-\_r_1d4\_ .labelBox{stroke:rgba(255, 255, 255, 0.15);fill:rgb(14, 14, 14);filter:none;}#chatgpt-mermaid-\_r_1d4\_ .labelText,#chatgpt-mermaid-\_r_1d4\_ .labelText>tspan{fill:rgb(237, 237, 237);stroke:none;}#chatgpt-mermaid-\_r_1d4\_ .loopText,#chatgpt-mermaid-\_r_1d4\_ .loopText>tspan{fill:rgb(237, 237, 237);stroke:none;}#chatgpt-mermaid-\_r_1d4\_ .sectionTitle,#chatgpt-mermaid-\_r_1d4\_ .sectionTitle>tspan{fill:rgb(237, 237, 237);stroke:none;}#chatgpt-mermaid-\_r_1d4\_ .loopLine{stroke-width:2px;stroke-dasharray:2,2;stroke:rgba(255, 255, 255, 0.15);fill:rgba(255, 255, 255, 0.15);}#chatgpt-mermaid-\_r_1d4\_ .note{stroke:rgb(58, 132, 63);fill:rgb(48, 48, 48);}#chatgpt-mermaid-\_r_1d4\_ .noteText,#chatgpt-mermaid-\_r_1d4\_ .noteText>tspan{fill:rgb(237, 237, 237);stroke:none;font-weight:normal;}#chatgpt-mermaid-\_r_1d4\_ .activation0{fill:rgb(48, 48, 48);stroke:hsl(0, 0%, 8.8235294118%);}#chatgpt-mermaid-\_r_1d4\_ .activation1{fill:rgb(48, 48, 48);stroke:hsl(0, 0%, 8.8235294118%);}#chatgpt-mermaid-\_r_1d4\_ .activation2{fill:rgb(48, 48, 48);stroke:hsl(0, 0%, 8.8235294118%);}#chatgpt-mermaid-\_r_1d4\_ .actorPopupMenu{position:absolute;}#chatgpt-mermaid-\_r_1d4\_ .actorPopupMenuPanel{position:absolute;fill:rgb(19, 33, 54);box-shadow:0px 8px 16px 0px rgba(0,0,0,0.2);filter:drop-shadow(3px 5px 2px rgb(0 0 0 / 0.4));}#chatgpt-mermaid-\_r_1d4\_ .actor-man circle,#chatgpt-mermaid-\_r_1d4\_ line{fill:rgb(19, 33, 54);stroke-width:2px;}#chatgpt-mermaid-\_r_1d4\_ g rect.rect{filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));stroke:rgb(31, 78, 148);}#chatgpt-mermaid-\_r_1d4\_ .node .neo-node{stroke:rgb(31, 78, 148);}#chatgpt-mermaid-\_r_1d4\_ [data-look="neo"].node rect,#chatgpt-mermaid-\_r_1d4\_ [data-look="neo"].cluster rect,#chatgpt-mermaid-\_r_1d4\_ [data-look="neo"].node polygon{stroke:url(#chatgpt-mermaid-\_r_1d4\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_1d4\_ [data-look="neo"].swimlane.cluster rect{filter:none;}#chatgpt-mermaid-\_r_1d4\_ [data-look="neo"].node path{stroke:url(#chatgpt-mermaid-\_r_1d4\_-gradient);stroke-width:1px;}#chatgpt-mermaid-\_r_1d4\_ [data-look="neo"].node .outer-path{filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_1d4\_ [data-look="neo"].node .neo-line path{stroke:rgb(31, 78, 148);filter:none;}#chatgpt-mermaid-\_r_1d4\_ [data-look="neo"].node circle{stroke:url(#chatgpt-mermaid-\_r_1d4\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_1d4\_ [data-look="neo"].node circle .state-start{fill:#000000;}#chatgpt-mermaid-\_r_1d4\_ [data-look="neo"].icon-shape .icon{fill:url(#chatgpt-mermaid-\_r_1d4\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_1d4\_ [data-look="neo"].icon-shape .icon-neo path{stroke:url(#chatgpt-mermaid-\_r_1d4\_-gradient);filter:drop-shadow( 1px 2px 2px rgba(185,185,185,1));}#chatgpt-mermaid-\_r_1d4\_ :root{--mermaid-font-family:-apple-system-body,ui-sans-serif,-apple-system,system-ui,"Segoe UI",Helvetica,"Apple Color Emoji",Arial,sans-serif,"Segoe UI Emoji","Segoe UI Symbol";}Step 2 endsTurn 10 endsAwait new admission boundarySpawn(parentCallId=C1)Record delegation originContinue independent workResult A + causal referenceDurable inbox insertionClaim at Step / TurnCommit accepted result contextNext model request

Subagent 的结果不应该通过一个迟到的回调，直接调用：

```
parent.session.append(
  'tool/result',
  oldStepResult
)
```

特别是在原 Step 已经关闭后，这样会破坏历史边界。

而应该由 Subagent Manager 将其作为独立的完成事实记录，再根据交付策略向父 Agent 投递结果。

DeepSeek Harness 的 Subagent 设计已将 `agent-message` 和 `subagent-settled` 作为不同来源，前者表示 Agent 主动发送的消息，后者表示 Runtime 报告的子任务完成事实。

[源码：Subagent 消息与生命周期](https://github.com/deepseek-ai/deepseek-harness/blob/8bd073392eef6f54e921a093b95076248eb08cbb/docs/subsystems/subagent.md?utm_source=chatgpt.com)

### 6.2 同步委派与异步委派必须采用不同的结果语义

这是非常关键的架构决定。

| 模式                   | Parent Step 是否等待 | Parent Step 结束后怎样处理                |
| -------------------- | ---------------- | ---------------------------------- |
| Foreground Subagent  | 等待子 Agent 结算     | 将结果作为原 Tool Call 的结果提交             |
| Background Subagent  | 不等待全部执行          | 原 Tool Call 返回任务句柄或启动结果；最终结果后续单独通知 |
| Continuable Subagent | 根据本次激活策略         | 保留独立 Session 和下一次继续执行的能力           |

如果一个工具返回了 `taskId`，就表示它返回的是“任务已经被接纳”，不能误认为“任务执行成功”。

例如：

```
{
  status: "accepted",
  taskId: "task-123",
  activationId: "run-456"
}
```

之后子任务完成，必须再形成新的事件：

```
{
  type: "task/settled",
  taskId: "task-123",
  result: { ... }
}
```

否则你无法解释一个已经结束的 Step 为什么突然又出现了新的工具结果。

## 七、安全边界：到底要防什么？

我建议将安全边界定义为六种，而不是只依赖 `AbortSignal`。

| 安全边界  | 要防止的问题                   | 关键机制                                  |
| ----- | ------------------------ | ------------------------------------- |
| 所有权边界 | 两个 Driver 同时修改同一 Session | Single Writer / Lease                 |
| 时间边界  | 已关闭的 Turn/Step 被迟到回调修改   | Execution Epoch / State Guard         |
| 因果边界  | 工具结果被错误归入其他 Step         | Call ID / Parent ID / Event Seq       |
| 上下文边界 | 模型请求运行中上下文被修改            | Immutable Request Snapshot            |
| 副作用边界 | 取消或重试导致重复执行危险操作          | Idempotency / External Reconciliation |
| 权限边界  | 子任务继承过大的能力或取消其他 Agent    | Scoped Capability / Ownership Check   |

其中有三个特别容易被低估。

### 7.1 取消边界不等于副作用安全边界

```
Tool: Deploy service
    ↓
HTTP Request sent
    ↓
User cancels Turn
    ↓
AbortSignal fired
    ↓
Remote service may already be deployed
```

所以工具执行状态至少需要区分：

```
type ToolExecutionState =
  | 'not-started'
  | 'running'
  | 'completed'
  | 'cancelled-before-dispatch'
  | 'aborted-after-start'
  | 'outcome-unknown'
```

对于已经开始的操作，`aborted-after-start` 不意味着外部副作用未发生。

DeepSeek Harness 的 `ToolCallRecovery` 对此已经作出明确区分：

- `TOOL_NOT_STARTED`：没有记录工具开始。
- `TOOL_OUTCOME_UNKNOWN`：工具调用已经记录，但结果没有可靠地记录。

尤其第二种，恢复时不能盲目重试。

[源码：session/src/repair.ts](https://github.com/deepseek-ai/deepseek-harness/blob/8bd073392eef6f54e921a093b95076248eb08cbb/packages/core/session/src/repair.ts?utm_source=chatgpt.com)

### 7.2 Step 关闭是逻辑屏障，不一定是持久化刷盘屏障

这是实现自己的 Harness 时需要特别注意的差异。

DeepSeek Harness 的 `session.append()` 更新内存事件日志并向持久化后端发布事件。`turn/end` 不直接等于后端已经完成同步刷盘。

`whenIdle()` 也主要表示 Agent 执行已经停稳，不自动等同于数据库事务或文件系统的持久化保证。

如果你的架构需要在关键 Step 之间保证崩溃后可恢复，应该额外定义：

```
Logical Commit
      ↓
Persistence Checkpoint
      ↓
Durability Confirmed
      ↓
Release External Dependency
```

是否每一个 Step 都需要同步持久化，要结合成本决定。

普通日志调查可以采用异步批量写入；涉及部署、删除、支付等不可逆副作用的工具，则可能需要更严格的执行前审计和写入确认。

### 7.3 多 Agent 不能仅靠 Session 隔离保证安全

Session 隔离只能解决模型历史的并发竞争，不能自动解决文件系统或其他共享资源冲突。

例如：

```
Subagent A 修改 src/config.ts
Subagent B 修改 src/config.ts
```

两者有独立的 Session，也仍然可能产生写写冲突。

所以除了 Session Single Writer，还应有资源级的策略：

```
interface ResourceAccess {
  key: string
  mode: 'read' | 'write'
}
```

不同资源可以并发，同一资源的冲突操作需要按明确的策略串行化或隔离。

对于 Coding Agent，可以优先采用独立 Worktree，再通过显式 Merge 合并代码改动。

## 八、建议的完整边界契约

下面这一套可以直接作为 Harness 实现与测试的基础。

### 8.1 Turn Contract

```
interface TurnRecord {
  sessionId: string
  turnId: number

  startSeq: number
  endSeq?: number

  status:
    | 'running'
    | 'completed'
    | 'aborted'
    | 'blocked'
    | 'error'
    | 'interrupted'

  lastStepId: number
  executionEpoch: number
}
```

规则：

- `turn/start` 一旦写入，必须最终形成终止记录；进程崩溃可以在恢复时补齐。
- 同一 Session 的活动 Turn 不得重叠。
- Turn 的取消信号对其当前执行过程有效，但不能直接撤销独立后台任务的完成事实。
- `turn/end` 之后不得再创建该 Turn 的新 Step。

### 8.2 Step Contract

```
interface StepRecord {
  sessionId: string
  turnId: number
  stepId: number

  startSeq: number
  endSeq?: number

  admittedMessageIds: string[]
  modelSelection: {
    provider: string
    model: string
  }

  attemptIds: string[]
  toolCallIds: string[]

  status:
    | 'running'
    | 'completed'
    | 'aborted'
    | 'failed'
    | 'interrupted'
}
```

这里的 `status`、`admittedMessageIds` 等属于建议增加的 Projection/元数据字段，不必要求都成为 DeepSeek Harness 原有的事件类型。

规则：

- 一个 Step 可以有多个 Attempt。
- 正常情况下一个 Step 只能有一次成功的 Assistant 决策结算。
- 成功响应中产生的所有 Tool Call 归属该 Step。
- 下一 Step 不得在前一个 Step 的受控工具执行尚未结算时开启。
- Step 结束后，不能接受迟到的原 Step Tool Result 直接写入模型可见历史。

### 8.3 Async Result Contract

对于跨 Step / Turn 的异步结果，建议定义：

```
interface AsyncResult {
  taskId: string
  activationId: string

  // 因果来源
  origin: {
    sessionId: string
    turnId: number
    stepId: number
    toolCallId: string
  }

  // 异步结果自己的状态
  status: 'completed' | 'failed' | 'cancelled'

  result: unknown

  // 投递目标，不等于执行来源
  delivery: {
    targetSessionId: string
    mode: 'next-step' | 'next-turn'
  }
}
```

这让“结果从哪里产生”与“结果什么时候被谁消费”完全分离。

## 九、五个必须覆盖的边界案例

这些案例比普通 Happy Path 更能验证 Turn/Step 的设计是否正确。

| 案例                                       | 预期安全语义                                    |
| ---------------------------------------- | ----------------------------------------- |
| 用户在 `preStep` 期间取消                       | Turn 可无 Step 结束；已 Claim 消息的去向必须明确         |
| 模型正在流式输出时取消                              | 不执行半生成的 Tool Call；已交付文本可形成 interrupted 历史 |
| Assistant 已生成 Tool Call，但尚未 Dispatch 就取消 | 工具不应执行；为请求的 Tool Call 生成明确的未执行结果          |
| 工具执行中进程崩溃                                | 恢复时补齐失败或未知结果，不能默认重放危险工具                   |
| Subagent 在父 Turn 结束后返回                   | 归属原始因果来源，但通过新消息准入进入父 Agent 的后续历史          |

### 9.1 取消发生在 `preStep` 与 `step/start` 之间

这是第一条临界竞态：

```
turn/start
    ↓
Inbox.claim()
    ↓
preStep awaits...
    ↓
cancel()
    ↓
No step/start
    ↓
turn/end(aborted)
```

此时不能声称 Step 被取消，因为 Step 根本还没有正式打开。

被取消的是 Turn 的准入过程。

### 9.2 取消发生在 `step/start` 与 Context Commit 之间

```
step/start
    ↓
prepareCall() awaits...
    ↓
cancel()
    ↓
step/end
    ↓
turn/end(aborted)
```

这是一个打开后没有有效 LLM Request 的 Step。

它应计入 Step 生命周期统计，但不计入已完成的模型决策数量。

### 9.3 取消发生在 Assistant 提交之后、Tool Dispatch 之前

```
assistant/message
    ↓
cancel()
    ↓
tool/call
tool/result(ABORTED_BEFORE_DISPATCH)
    ↓
step/end
turn/end(aborted)
```

这里的 `tool/call` 是审计与结果配对记录，不代表工具体实际执行成功或甚至已启动。

这个区别不能省略，否则后续恢复时会错误地判断某个副作用已经发生。

### 9.4 工具执行中断，但外部结果未知

```
tool/call C1
    ↓
External API sent
    ↓
Process crashes
    ↓
No tool/result
```

恢复时：

```
tool/result(
  callId=C1,
  error=TOOL_OUTCOME_UNKNOWN
)
step/end
turn/end(interrupted)
```

这是对历史进行语义闭合，不是把外部操作真正撤销或完成。

### 9.5 模型自然结束，但恰好有 Steering 到达

DeepSeek Harness 在 Step 完成后会检查 `next-step`，并在即将关闭 Turn 时运行 `agent/turn-stopping`。

如果该边界之前又出现了有效 Steering：

```
Step 3 → Final Answer
    ↓
next-step 收到用户修正
    ↓
Step 4 → 重新推理
    ↓
turn/end
```

因此，一次模型返回 Final Answer 不必然意味着 Turn 立即关闭。

真正的 Turn 完成，应当由 Driver 判断当前没有需要继续处理的 Step，并提交 `turn/end`。

## 十、最终要建立的三个边界层次

将所有细节收敛之后，我建议把设计哲学明确成下面三个等级。

Turn = Ownership Boundary

执行所有权

回答“这次连续执行由谁负责、什么时候终止、取消影响谁”。

其核心约束是单 Driver、受控取消、终止后不得重新执行。

Step = Causal Settlement Boundary

决策因果结算

回答“模型基于哪些事实决策、发起了哪些工具、结果何时完整、何时能继续下一轮推理”。

其核心约束是稳定请求快照、工具结果配对、顺序提交、下一 Step 屏障。

Session = History Consistency Boundary

历史一致性

回答“哪些事实已经被接受、哪些可以被模型观察、哪些在重启后可以重建”。

其核心约束是有序事件日志、单写者、投影一致性与恢复闭合。

而 Attempt 和 Tool Call 是这三种边界内部更细粒度的工作单元：

- Attempt 负责隔离单次模型请求的流式输出、失败、重试与计费。
- Tool Call 负责隔离单个工具的审批、执行、副作用、取消与结果归属。

对于异步并发推理，最重要的原则由此变得非常清晰：

> 异步任务可以跨越父 Agent 的 Turn/Step 生命周期继续运行，但不能跨越其历史提交权限。它可以保留原始因果归属，却必须通过新的准入边界才能把结果交给后续模型推理。

这句话是整个架构最值得严格执行的约束。

如果你准备从头实现一套 Harness，我建议首先把 Turn/Step 状态机、消息准入、工具结果配对、取消收敛、Subagent 异步归因 做成强约束并配套竞态测试，再引入更复杂的并发推理 DAG。否则并发越强，历史与执行状态之间的分歧就越难处理。
