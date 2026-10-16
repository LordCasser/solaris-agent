# 从一次输入追到执行结束：端到端源码阅读入口

本组研究按**真实执行路径**组织：从输入的生产者开始，跨过传输、接纳、调度、模型调用和工具执行，再沿结果返回到调用程序或界面。此前的权限、压缩、插件等专题仍用于局部深入，但不替代这条连续调用链。

研究日期：2026-10-16。固定版本见[来源清单](../sources/manifest.json)。文中的运行场景是基于源码的静态执行推演，**不是本轮启动程序得到的运行日志**。不以“所有代码路径均已穷尽”描述研究覆盖。

## 1. 先选真实入口，不能把不同运行时拼成一条虚构调用链

| 对象 | 本次追踪的入口 | 完整文档 |
|---|---|---|
| Grow | TUI 用户提交，经客户端、ACP、SessionActor 到模型/工具，再回 TUI | [Grow：输入到完成](../research/grow/input-to-completion.md) |
| Pi coding-agent | 经典 CLI/TUI 输入，经过 AgentSession、agent-core、pi-ai 与工具执行 | [Pi coding-agent：输入到完成](../research/pi-coding-agent/input-to-completion.md) |
| Pi Durable | 固定快照的官方程序化输入示例，经过 Conversation、Session、Scheduler、Task 与宿主观察 | [Pi Durable：输入到完成](../research/pi-durable/input-to-completion.md) |
| DeepSeek Harness | 实际 Web 输入组件，经客户端 remote call、宿主 command、AgentLoop 到 provider/工具，再回 Web | [DSH：输入到完成](../research/deepseek-harness/input-to-completion.md) |
| Cordis | DSH 应用启动时的真实装配，及一次工具调用经过的注册、依赖、hook、重载与释放 | [Cordis：应用执行接线](../research/cordis/application-execution-chain.md) |

Pi Durable 的固定快照没有可直接套用的 TUI Enter 链，因此以官方示例的程序化输入作为起点；真实模型适配与 faux 示例分别标明。Cordis 自身不是 Agent，不能给它补造模型循环；应研究它如何参与 DSH 的装配和执行。DSH vendored Cordis 与独立上游版本分别标注。

### 同一句输入在各系统里经过什么

以下是已追踪主线的压缩地图；每个箭头的真实调用、载荷转换及异步边界在上表对应文档内展开。

| 系统 | 输入、执行与回流的连续主线 | 不能混同的身份/状态 |
|---|---|---|
| Grow | Enter → `Action::SendPrompt` → dispatcher / 本地 queue → Effect / ACP `PromptRequest` → `MvpAgent::prompt` → `SessionCommand::QueuePrompt` → immutable Input / admission / FIFO → foreground worker / Turn / Step → `ConversationRequest` → Responses HTTP/SSE → accepted response → ReadFile / ToolResult → 下一 Step → canonical terminal / completion mailbox → RPC 与 TUI 终结收敛 | prompt 的业务身份、ACP 请求关联、Input/Turn/Step/Attempt、Timeline Surface 坐标不是一个 ID；`TurnSubmitting` 不等于 shell 已开始推理 |
| Pi coding-agent | Editor submit → InteractiveMode → `AgentSession.prompt` / `_startRun` → `Agent.prompt` → `runAgentLoop` → 请求投影与 pi-ai adapter → Anthropic HTTP/SSE → 统一 Agent events → tool execution / result → 下一请求 → AgentSession listeners / SessionManager → TUI | AgentMessage 的运行态、SessionManager 分支 entry、provider toolCallId 和 UI component 各有归属；public event 与 append 不在同一时点 |
| Pi Durable | 宿主 `Conversation.submit` → admission transaction（user entry + submission + generation）→ Storage commit / publication → scheduler reserve / phase → prepare / request → provider 或 faux → ToolTask intent commit → NodeExecutionEnv / 结果事务 → 新 generation → answer / receipt settlement → watch 或宿主读取最终 entry | SubmissionId 是接纳/回答回执，EntryId 是历史，TaskId 是执行；task completed 与 submission 已回答不总是同一事件 |
| DSH | Web composer → SessionInputShell / InputHub → Conversation / Client Session → HTTP Remote → Host prompt command → logged inbox → turn / step / attempt → prepared LLM call → DeepSeek HTTP/SSE → ToolRuntime / read / fs → tool/result / 下一 step → host follow → client stream 对账 → conversation assembler → React MarkdownText | 业务 SessionRequestId、传输 RpcId、inbox occurrence id、durable seq、live attemptId/revision 与展示 node key 不可互换 |

这里选用的 provider 与工具是具体追踪分支，不表示所有实例都默认选择它们。例如 DSH 的 direct read 分支明确以 native 工具模式为前提；Pi Durable 的 faux 工具示例与真实模型示例分开推演，没有拼成一次不存在的运行。

## 2. 每条主线的读法

按下面顺序阅读每篇中的实际函数、消息及状态变化；这是共同的阅读坐标，不要求各项目有同名模块：

1. **输入发生在哪里**：哪个 UI handler 或宿主调用产生请求；命令、附件、模板、扩展是否先改写或消费它。
2. **请求怎样到达执行者**：本地调用、远端 RPC、channel、事件注册各自怎样接通；传输成功与执行接纳是否不同。
3. **谁拥有本次工作**：会话、run、turn、step、attempt、task 的实际关系；忙时输入归本轮还是下轮。
4. **真正发送什么给模型**：配置、角色、工具、提示词、历史、运行时信息的取样时点；转为具体 provider wire 的路径。
5. **流式返回怎样被消费**：原始 SSE/事件解码、增量归约、错误分类、取消、日志与 UI 的顺序。
6. **工具怎样真的执行**：模型调用参数到 registry、hook、授权、具体 executor；输出怎样闭合对应调用并进入下一次模型请求。
7. **什么使循环继续或结束**：工具结果、steer/follow-up、子任务消息、hook、压缩、重试及预算；谁有权宣布完成。
8. **退出之后还剩什么**：持久事实、未落盘队列、UI 投影、可恢复 checkpoint、不可确定外部副作用分别是什么。

每篇在关键跳转处给出 caller→callee，或消息发送→注册/接收的证据；同时记录载荷、owner、异步等待和提交点。单看一个公开接口、函数名或目录存在，不足以证明整条链已经接通。

## 3. 分支沿执行过程展开

正常输入不一定走到模型；一次模型请求成功也不一定代表用户任务结束。本组材料沿相关主线追踪：

- 输入被命令或扩展消费的出口；
- 直接回答与工具调用回环；
- 执行期间再次输入、排队或 steering；
- 审批等待、子任务等待及回报；
- provider 错误、retry、上下文溢出和压缩；
- 用户取消、断线、关闭、重启与恢复；
- 插件或配置变化对尚未开始和已经在途调用的不同影响。

哪些分支完整追到具体执行器，哪些仅给接线或现有专题，哪些未覆盖，在每篇的覆盖说明中分别列出。没有将某一模型适配器或某一工具的静态路径推广为所有 provider、平台和插件的统一保证。

## 4. 追完链路才看得到的差异

### 4.1 “已经显示”与“已经提交”没有统一顺序

经典 Pi 的 `AgentSession._handleAgentEvent` 先 await 扩展事件，再向 public listeners 发事件，随后在 `message_end` 分支调用 SessionManager append。不能从 UI 已收到 message_end，反推同一消息此前已保存。另一方面，AgentSession 的 public `_emit` 返回 void，并不 await 每个 UI listener；也不能把上游对 listener 的 await 推广为整条 UI 链的背压。来源：[_handleAgentEvent](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session.ts#L1144-L1168)、[_emit](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session.ts#L1040-L1044)。

Pi Durable 的宿主示例则从 committed LiveDoc 观察 partial，随后等 submission receipt，停止 watch，再读取最终 answer entry 补齐最后未提交为 partial 的尾部。这里也不能把 receipt done 当作全部文字已经输出到 stdout；宿主显式承担补尾。MemoryStorage 的 commit 只在进程中成立，不等于磁盘耐久。来源：[真实模型示例](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/16-real-model.ts#L39-L69)。

Grow 的用户回显、候选流、工具卡、会话终结通知也各有不同生产者和提交条件；DSH 则把 transient stream 与 durable settlement 在客户端按 attempt 归并。具体时序分别在[Grow回程](../research/grow/input-to-completion.md)和[DSH回程](../research/deepseek-harness/input-to-completion.md)中展开，不能统称为“显示之前必定持久化”。

### 4.2 插件更新是否影响本次调用，要看解析发生在哪一刻

DSH `dispatchToolBody` 在实际执行前才再次 `resolveExecution`，然后 await 所得实现的 `tool.execute`。这意味着“调用已创建”“审批/包装器已进入”“工具 body 已开始”不能作为同一个冻结点：在 dispatch 前替换或卸载实现，与 body 开始之后的替换，影响不同。来源：[dispatchToolBody](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/tools/src/index.ts#L1567-L1602)。

同时 Cordis waterfall 会捕获回调链，preset generation 又有自己的使用者生命周期。不能由“工具在 dispatch 时解析”推断所有 hook/preset 也在该时点刷新。完整配置更新、模块 HMR 与在途调用的区别见[Cordis应用接线](../research/cordis/application-execution-chain.md)。

这些差异不是目录结构能直接回答的，需要同时追发送者、注册点、接收者以及返回路径。

## 5. 和原专题如何配合

- 需要先理解系统怎样工作：从上面的端到端文档开始。
- 需要比较压缩一致性、权限模型或通信机制：读[运行机制对照](runtime-mechanisms.md)，再进入对应局部专题。
- 需要理解代码怎样拆包、接口怎样暴露：读[软件工程专题](software-engineering/README.md)。
- 需要解释为什么发生某次架构改变：回到项目内的提交历史分析与固定来源。

本组材料客观记录实现与取舍，不据此确定 Solaris 的产品需求或组织方案。
