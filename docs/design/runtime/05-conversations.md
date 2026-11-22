# 5. 对话执行与委派

本章定义对话轮次（`Turn`）与业务输入（`Submission`）的投递状态机、受监督父子对话委派、有界并发控制、模型与工具交互闭环、停止与恢复优先级裁决，以及停稳等待（`whenIdle`）和 workflow 工具事实读取。

- **当前已实现范围（v0.2.0）**：`interactive` 的 `followUp` 排队、`steer` 同轮主步并入与终态回退、`interruptAndSend` 停止当前轮后启动新轮、已闭合 step 前缀压缩、基于 `limits.maxConcurrentTools` 的普通工具批次有界并发、受监督递归委派（`maxGeneration`、`maxChildren`）、`observe(wait=true)` 无采样等待与防环检查、workflow 同阶段多 key 并行调查与已提交工具事实读取均已在三语言交付。
- **后续阶段目标设计**：不停止当前 `Turn` 的原位请求打断（in-turn `interrupt`）仍属后续规划。

## 5.1 保存实际需要继续的工作

运行时按四类通道的实际推进责任保存最小持久状态：

- `generation` 仅保存唯一 `Submission`、模型请求与输出校验结果；
- `workflow` 与 `loop` 保存关联 `Submission` 的流程检查点（`checkpoint`），仅在调查阶段按需创建 `Conversation`；
- `interactive` 与各类调查子对话通过 `Conversation` 和 `Turn` 维护连续上下文与模型-工具循环。

在对话内部，一次已提交的助手决策及其关联工具批次构成一个逻辑步（`step`，由 `(conversationKey, assistantMessageIndex)` 标识）。当该次模型响应的 `answer` 请求、`attempt` 以及全部 `tool_calls` 的配对回执均已落盘时，该 `step` 即告闭合，可安全纳入阻塞上下文压缩的候选前缀。

### 5.1.1 Submission 与 turn

每条被持久接纳的对话输入保存唯一 `submissionId`、外部幂等 `requestId`、来源、解析与渲染结果、接纳顺序、绝对截止时间（`deadlineAt`）以及投递状态（`delivery`）：

| `delivery` 状态 | 语义与转换条件 |
|---|---|
| `queued` | 尚未并入具体模型上下文：`next-turn` 队列项按 FIFO 等待启动新 `Turn`；`next-step`（即 `steer`）等待当前活动 `Turn` 到达主步边界认领（claim） |
| `pending` | 预留给未来同轮原位打断（in-turn interrupt）的中间状态，当前公开 API 不产生该持久状态 |
| `included` | 已在提交边界正式并入某个 `Turn` 并写入对话历史 |
| `discarded` | 在并入前因显式取消、超过自身 `deadlineAt` 或前序 `Turn` 失败/取消而被撤销；记录原因码且不产生回答 |

每个 `Conversation` 在同一时刻最多只有一个未收尾的活动 `Turn`：

1. **启动新轮（`followUp`）**：当无活动 `Turn` 时，调度器按接纳顺序取出队首第一条未过期的 `next-turn` 输入，在同一提交批次中创建新 `Turn`、将该输入标为 `included` 并追加为用户消息；若队首输入已过期，则直接标为 `discarded` 并继续检查下一项。
2. **同轮补充（`steer`）**：在活动 `Turn` 运行期间通过 `steer` 接纳的输入初始处于 `queued`（`next-step`）。当当前模型响应的工具批次全部完成配对回执后（或准备提交最终回答前），调度器在主步边界认领所有未过期的 `steer` 输入，将其追加到当前 `Turn` 历史并把 `Turn` 的截止时间收紧为 `min(turn.deadlineAt, steer.deadlineAt)`。若当前 `Turn` 在认领前已进入终态，尚未认领的 `steer` 在同一终态批次中自动回退为普通 `next-turn` 排队输入，按原接纳顺序参与后续新 `Turn`。
3. **打断重发（`interruptAndSend`）**：当主对话忙碌时调用 `interruptAndSend`，运行时在单次原子提交中完成三件事：为当前活动 `Turn` 写入持久停止决定、按 `queue` 策略（`discard` 或 `preserve`）处置既有排队项、接纳本次新输入入队。待旧 `Turn` 在有限时间内完成取消收尾后，调度器自动以该新输入启动下一轮。

### 5.1.2 最终回答与配对完整性

模型输出的流式增量（`delta`）或工具批次中的文本不构成主轮完成。interactive 主轮以无工具调用的正常助手回复为最终候选。运行时先处理待认领的 `steer`、内部 `send` 与未收尾的子对话，再在同一批次中追加助手消息、更新 `Turn` 并将正文保存为关联 `Submission` 的 `output`。起始 `followUp` 与中途并入的 `steer` 共享该结果。

主轮不装配 `end`。模型仍返回 `end` 时按未启用工具保存配对回执，并在原额度内继续采样。带结束 schema 的调查和委派子对话用 `end` 提交结构化候选。 [主轮完成合同](../../../openspec/specs/interactive-channel/spec.md#requirement-主轮以最终助手回复完成)

## 5.2 受监督的对话委派

开启 `channel.delegation` 的通道允许对话在 `delegation.targets` 声明的候选配置范围内创建受监督的子对话（Child Conversation）：

- **生命周期工具**：运行时向具备委派资格的对话自动注入 `conversation_create`、`conversation_observe` 与 `conversation_cancel` 三个内置工具（若代数已达 `maxGeneration` 则不再注入 `conversation_create`，但仍保留 `conversation_observe` 供等待既有目标）。
- **原子创建与代数约束**：调用 `conversation_create` 时，运行时核对目标 `configurationKey` 是否在 `delegation.targets` 中、当前递归代数 `generation + 1 <= maxGeneration` 以及当前会话活动子对话数是否低于 `maxChildren`。校验通过后，在同一提交批次中创建子 `Conversation`、初始 `Submission` 与初始 `Turn`，并将子对话的截止时间收紧为 `min(parent.deadlineAt, requestedDeadlineAt)`。
- **监督与级联收尾**：子对话没有脱离父级的独立生命周期。父 `Turn` 在提交最终完成结果前，其名下创建的全部子对话必须已进入终态并完成本地收尾；若父 `Turn` 失败、超时或被取消，运行时在同一停止批次中级联标记所有未完结后代子对话为取消，并等待整棵子树完成有限收尾后才确认父级终结。

## 5.3 调度与有界并发

单个服务进程内的并发通过两级信号量与单会话串行提交队列协同控制：

1. **单会话状态变更串行化**：每个 `Session` 内部的状态读取校验与 JSONL 写入严格串行执行，彻底消除同一会话内父子对话或并发工具写坏日志的竞态。
2. **外部 I/O 许可分离**：模型流式请求与外部工具执行在提交队列锁之外运行，分别受服务级模型并发配额与工具并发配额控制。处于 `blocked`（等待授权）、`observe(wait=true)`（挂起等待子对话）或 `loop` 定时等待中的工作不持有任何模型或工具并发许可，避免父对话等待子对话时发生信号量死锁。
3. **同对话工具批次有界并发**：同一模型响应产生的多个普通外部工具调用按 `limits.maxConcurrentTools`（缺省为 1，即串行）分组并发派发；每个调用独立保存证据与有界投影，按模型原始调用顺序全部配对闭合后才进入下一轮模型请求。

## 5.4 模型与工具交互

在单个 `Turn` 的 ReAct 循环中，每次迭代严格遵循以下阶段：

1. **上下文准备与请求冻结**：汇总固定指令、锁定知识、有效历史（含已采用的压缩摘要）以及最新并入的 `steer` 或内部 `send` 消息，计算完整输入预算。若超出预算且存在可压缩的已闭合历史前缀，先执行一次阻塞摘要压缩；随后保存冻结的模型请求记录（`requestRef`）。
2. **发起采样 Attempt**：登记新的 `attempt`，复核当前主体对 `model` 及汇总 `sources` 的 `execute` 权限，通过协议层接收流式事件。
3. **响应分支处理**：
   - 若响应因 `length` 截断或格式非法结束，直接按失败收尾，不执行半截响应中的工具调用；
   - 若响应包含 `toolCalls`，写入助手工具调用消息并为每个调用创建持久 `callRef`，经 §1.8 执行门派发工具、落盘证据并生成配对 `tool` 回执消息，随后进入下一主步；
   - 若在 `workflow` 调查对话中模型未调用任何工具便停止输出，但尚未调用必备的本机 `end` 工具，运行时在剩余截止时间与模型调用额度内自动追加一条系统纠正提示，要求模型补调 `end` 提交结构化结论；
   - 若在 `interactive` 主对话中模型正常结束且无工具调用，完成资格检查通过后提交最终助手消息与 `Turn` 终态。

## 5.5 停止、有限收尾与恢复顺序

在分布式或异步环境中，用户取消、执行期限到期、权限撤销与模型/工具正常返回可能同时到达。运行时在単会话串行提交边界按以下优先级确定性裁决：

1. **已持久化终态不可篡改**：一旦 `Submission` 或 `Turn` 已提交 `completed`、`failed` 或 `cancelled` 终态，任何迟到的网络响应、定时器触发或取消请求均不再改变该终态。
2. **首个有效停止决定锁定结果方向**：当工作尚未进入终态时，若取消请求或期限到期先于模型/工具成功结果提交了持久停止决定（`cancelRequested` 或 `deadline`），该工作即被锁定为非成功方向。此后即使在途模型流或外部工具刚好返回了完整有效数据，运行时也严禁将其采纳为成功回答，而是丢弃迟到成功候选，直接生成配对的停止回执（`cancelled` 或 `deadline`）完成收尾。
3. **同次检查中期限优先于撤权**：若在同一检查点同时发现已过 `deadlineAt` 与授权变为 `deny`/`unknown`，优先按确定性的 `deadline` 收尾，避免已过期的任务因授权状态波动无限滞留在 `blocked`。
4. **配对回执闭合保证**：无论因取消、超时、撤权还是进程崩溃中断，任何已写入对话历史的助手 `tool_calls` 都必须在 `Turn` 收尾前补齐一一对应的 `tool` 回执消息（记录为已保存证据停止或外部结果未知 `result-unknown`），确保后续新 `Turn` 或 `rewind` 分支不会看到悬空的工具调用。
5. **有限本地收尾（Bounded Settling）**：写入停止决定后，运行时向在途模型流和工具发出取消信号（`abortSignal`），并在有限收尾超时内等待本地任务退出以释放并发许可。

## 5.6 状态查询与停稳等待

- **只读状态投影**：会话视图（`view`）、输入列表（`inputs`）、活动快照（`activity`）与观察流（`watch`）均从已提交的 JSONL 事实派生，查询过程不触发模型调用、不写日志、也不自动恢复中断工作。
- **停稳等待（`whenIdle`）**：`whenIdle` 供调用方（尤其是在发起 `rewind` 或 `rebind` 前）等待会话内所有在途异步工作彻底停稳。运行时检查当前是否存在未终结 `Turn`、排队输入、无 `Turn` 的活动输入、在途外部调用、归属于活动工作的未决 `attempt`、未收尾子对话、未消费内部来信或正在进行的关闭流程；若计数全为零则立即返回，否则等待当前活动提交与收尾任务结算后返回（注：已被取消且完成本地收尾的工作所遗留的历史孤儿 `attempt` 记录不阻塞 `whenIdle`）。
- **Workflow 已提交工具事实读取（`toolFacts` / `readToolValue`）**：在 `workflow` 与 `loop` 的 `advance` 回调及会话只读接口中，宿主可按调查身份与稳定提交边界分页读取已闭合工具调用的事实记录（含状态 `succeeded`/`failed`/`cancelled`/`result-unknown`、参数与结果摘要），并通过 `readToolValue` 按 UTF-8 安全字节边界分段读取大体积参数或原始证据附件。

## 5.7 Workflow 与委派收尾

在 `workflow` 与 `loop` 中，流程由关联外部 `Submission` 的检查点驱动：

- **规划与报告 vs. 调查对话**：无工具的规划或汇总请求（`context.request`）直接发起单次受控模型调用，不创建 `Conversation`，也不占用活动子对话名额；阶段取证（`context.investigate`）创建独立的单 `Turn` 调查 `Conversation`，并计入 `maxChildren` 名额。
- **同阶段多 key 并行与串行合并**：宿主可在单次 `advance` 回调中通过原生异步并发（如 `Promise.all`、`asyncio.gather`、`tokio::join!`）同时等待多个不同稳定 `key` 的 `investigate` 或 `request`。各调查拥有各自独立的上下文与配额，运行时在单会话提交队列内按稳定 `key` 串行合并检查点状态；只有当本次 `advance` 发起的全部调查及其后代子对话均已完成并收尾后，才允许执行 `context.save(checkpoint)` 推进阶段或 `context.finish(candidate)` 提交最终结果。
