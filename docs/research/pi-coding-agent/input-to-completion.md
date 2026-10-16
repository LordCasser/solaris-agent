# Pi classic coding-agent：从 Enter 到响应完成的执行链

## 范围、版本与读法

本文追踪 `@earendil-works/pi-coding-agent` 的默认交互式 CLI，不把 `pi-durable` 的任务、事务、恢复协议混进来。源码固定在 `earendil-works/pi@9a3ca68bda4db67efc506ec114bffe64635e8569`；下文所有行号均指这一提交。已先读仓库 `AGENTS.md`，只做源码读取，没有启动 Pi、执行其工具、安装依赖或请求模型。所有“时序”都是根据调用点与已注册回调做的**静态推演，不是运行记录**。

主线选定：终端正常交互、项目资源已经完成信任判断、已选可用的 Anthropic 物理模型、普通用户文本。随后分别展开纯回答、一次 `read` 工具回环、忙时第二输入/取消、恢复与分支。输入内容不会决定模型一定调用什么；工具例假设服务端确实返回指定 `tool_use`。

入口边界：`packages/coding-agent/package.json:9-11` 把 `pi` 指向其 CLI bundle；`src/cli.ts:1-6` 调 `setupCli(); main(process.argv.slice(2));`。本次主线的创建点是 `new Agent`、`new AgentSession`，不是 Durable Harness。`PI_EXPERIMENTAL === "1"` 的 helper 目前被 startup-ui/footer 引用，没有在 `main → createAgentSession` 中选择另一套 durable loop。不能据历史 CHANGELOG 的实验 harness 描述，推定当前 `pi` 已用 Durable。独立 Durable 路径见 [Pi Durable 分析目录](../pi-durable/)。

为减少反复书写长路径，下文 `CA` 指 `packages/coding-agent/src`，`A` 指 `packages/agent/src`，`AI` 指 `packages/ai/src`，`TUI` 指 `packages/tui/src`。文中证据链接使用固定 SHA，不使用 main 分支。

## 1. 进程尚未收到 Enter，哪些对象已经确定

### 1.1 bootstrap 不是直接 `new Agent`

`cli.ts → setupCli` 设置 process title、`PI_CODING_AGENT=true`、`AI_AGENT=pi`，先配置 HTTP dispatcher；随后 `main(args)` 先处理 auth/package/config/MCP 管理命令，它们可以提前返回，未必创建聊天会话。普通聊天才 `parseArgs`，`resolveAppMode` 依次优先 rpc、json、`--print`/非 TTY，最后才 interactive。相关实际调用见 [CLI](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/cli.ts#L1-L6)、[setup](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/cli/setup.ts#L4-L13)、[模式分支](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/main.ts#L112-L123)、[main bootstrap](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/main.ts#L574-L696)。

会话路径先于 cwd-bound services 选定：`createSessionManager(parsed,cwd,sessionDir,settings)` 对 `--no-session` 建内存 manager；对 `--fork` 分叉；对 `--session` 解析路径/ID；对 `--resume` 展示列表；对 `--continue` 选 recent；否则新建。跨项目的 ID 匹配和显式路径并非完全相同，前者可能询问是否 fork 到当前目录。然后检查 session cwd 是否存在；**用最终 session cwd 重新建立设置、资源和模型服务**，不能把启动目录的项目设置直接套给另一个会话。[会话选择 caller→callee](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/main.ts#L358-L448)、[最终 cwd 与 trust](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/main.ts#L686-L805)。

真实构造链是：

```ts
// main.ts:842,866,953,984，省略非关键参数
const created = await createAgentSessionFromServices({ services, sessionManager, ... });
const runtime = await createAgentSessionRuntime(createRuntime, { cwd, agentDir, sessionManager });
const interactiveMode = new InteractiveMode(runtime, { initialMessage, initialImages, ... });
await interactiveMode.run();
```

`createRuntime` 是 main 持有的 async factory，供初始创建和日后 session replacement 复用。`createAgentSessionServices` 先创建 `ModelRuntime`、`SettingsManager`、`DefaultResourceLoader` 并 `await reload()`，把 extension loader 暂存的 provider/native-provider/virtual-model 注册应用到 ModelRuntime，然后本地 `refresh({allowNetwork:false})`。`createAgentSessionFromServices → createAgentSession` 是直接函数调用，传已有 services，不是通过消息队列创建另一进程。[factory 与模式运行](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/main.ts#L842-L996)、[service 构造与转交](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session-services.ts#L141-L233)。

### 1.2 此时已加载资源，尚未把整份 skill 正文塞入请求

设置是 global/project/overrides 合并，project 层受 trust 状态控制（`settings-manager.ts:142-146,193-194,335-367`）。resource loader 解析 package/显式 CLI paths，筛 enabled，加载 extensions、skills、prompt templates、themes，再取上下文文件和 SYSTEM/APPEND_SYSTEM。`--no-*` 不是简单“把所有输入来源删掉”：例如 noSkills 分支仍合并显式路径。项目 SYSTEM/APPEND_SYSTEM 只有 trusted 才优先，否则找 global；CLI 明确的 prompt source 优先于发现结果。[资源路径选择](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/resource-loader.ts#L513-L677)、[SYSTEM 发现](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/resource-loader.ts#L1213-L1239)。

上下文文件另有明确顺序：每目录第一个存在的 `AGENTS.override.md / AGENTS.md / AGENTS.MD / CLAUDE.md / CLAUDE.MD`；global agentDir 在前，再祖先根目录到 cwd；linked worktree 有避免重复主仓库上下文的逻辑。这里 `loadProjectContextFiles({cwd,agentDir})` 本身**没有 projectTrusted 参数**，不要泛化成“不信任则所有项目文本都忽略”。[上下文发现](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/resource-loader.ts#L184-L273)。

extension 是执行 factory 注册，不是凭函数名字自动生效：loader `await factory(load.api)`；`pi.on(name,handler)` 把 wrapper 放进 `extension.handlers`；`registerTool` 放进 `extension.tools` 并请求 refresh。构造 AgentSession 时 `new ExtensionRunner(extensions, runtime,cwd,sessionManager,modelRegistry)`；refresh 把 builtin 与 registered tool definitions 包为 `AgentTool`。因此后文每个 hook 都有可查的注册表来源。[factory/注册](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/extensions/loader.ts#L270-L301)、[执行 factory](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/extensions/loader.ts#L613-L630)、[session 建 runtime](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session.ts#L3525-L3687)。

### 1.3 状态 owner，而不是一个“大 session”

| owner | 主要状态 | 本条链上的意义 |
|---|---|---|
| InteractiveMode / Editor | 输入缓冲、paste markers、pendingUserInputs、onInputCallback、streamingComponent、pendingTools、compaction 输入队列 | 输入与呈现，不拥有权威历史 |
| AgentSessionRuntime | 当前 session/services、createRuntime factory、rebind callback | 切会话时替换完整 cwd-bound runtime |
| AgentSession | prompt/loadout options、ExtensionRunner、retry/compaction/abort 状态、文本形式待发消息、SessionManager | 编排、hook、历史投影、恢复策略 |
| Agent (`pi-agent-core`) | messages、model、tools、activeRun AbortController、steering/followUp queues、streamingMessage/pendingToolCalls | 当前一次 loop 与运行中状态；不负责 JSONL 文件 |
| SessionManager | fileEntries、byId、leafId、sessionFile、flushed | 树历史及 canonical projection，负责同步文件写入 |
| provider stream | 可变 AssistantMessage、block index/partialJson、event FIFO、final result promise | 单次网络请求的增量归约 |

`createAgentSession` 用 `buildSessionContext()` 的 messages 初始化 Agent；恢复 model selection/思考级别，缺失时才 fallback。AgentSession 构造立即 `agent.subscribe(this._handleAgentEvent)`，安装 tool/next-turn/request/boundary/context-projection hooks，再建工具 runtime。源码使“loop 无须知道 UI 或 JSONL”成为具体依赖边界。[SDK 创建](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/sdk.ts#L191-L280)、[Agent 构造与 callback 注入](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/sdk.ts#L411-L480)、[AgentSession 注册回调](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session.ts#L512-L526)。

## 2. 真正的 Enter 如何进入 `session.prompt`

### 2.1 字节→Editor→Promise 的桥

1. TUI `start()` 把 `(data)=>handleTerminalInput(data)` 注册到 `terminal.start`。ProcessTerminal 开 raw mode，`process.stdin.on("data",stdinDataHandler)`；handler 把字符串喂 stdinBuffer，拆分 escape/paste sequence 后 forward 到 inputHandler。不是每个 stdin chunk 都直接被认作一个字符。
2. TUI 输入监听器/协议处理后，调用 focused component 的 `handleInput(data)`。默认 focus 是 `CustomEditor`；它先检查 extension shortcuts/app actions，未命中才 `super.handleInput(data)`。
3. `Editor.handleInput` 匹配配置键 `tui.input.submit`。若光标前有反斜杠则改成换行；否则 `submitValue()` 展开 paste markers、trim、清空输入状态、同步调用 `onSubmit(result)`。**它没有 await async onSubmit**。
4. InteractiveMode 初始化时先挂 startup-only submit（只还原文字并提示 startup），UI start 后再 `setupEditorSubmitHandler()` 替换为正式处理器；不是启动期间 Enter 立即发模型。
5. 普通 idle 输入走 `onInputCallback(text)`；若 run 主循环暂未挂 callback，则进 `pendingUserInputs`。`getUserInput():Promise<string>` 要么 shift 已排消息，要么注册 resolve callback。`run()` 正在 `await getUserInput()`，收到后 `await this.session.prompt(userInput)`，完成后才重新等下一次 idle 输入。

跨包证据：[terminal 注册](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/tui/src/terminal.ts#L193-L290)、[TUI callback](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/tui/src/tui.ts#L927-L940)、[focus 转交](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/tui/src/tui.ts#L1119-L1129)、[CustomEditor](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/modes/interactive/components/custom-editor.ts#L88-L147)、[Enter](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/tui/src/components/editor.ts#L908-L922)、[submitValue](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/tui/src/components/editor.ts#L1364-L1377)、[主循环](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/modes/interactive/interactive-mode.ts#L1230-L1260)、[输入 Promise](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/modes/interactive/interactive-mode.ts#L4258-L4269)。

### 2.2 并非所有 Enter 都进入模型

正式 onSubmit 先 trim/空输入返回，再依次匹配内置命令，随后 `!`/`!!`，随后 compaction/streaming 分支，最后才 resolve idle 输入。`/model`、`/compact`、`/tree`、`/resume` 等被 UI 消费；`!cmd` 执行用户 bash，`!!cmd` 还排除模型上下文，均不是助手生成的 tool call。繁忙时 Enter 直接 `await session.prompt(text,{streamingBehavior:"steer"})`，不经过那个被当前 prompt 占着的 `getUserInput` 循环。[实际判别顺序](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/modes/interactive/interactive-mode.ts#L3199-L3398)。

`AgentSession.prompt(text:string, options?:PromptOptions)` 再做以下顺序，不能调换：

```text
agent_settled 分发中？→ deferred action
/extension-command？→ await command.handler(args, createCommandContext()) → handled return
手工 compaction active？→ throw
await input handlers(text,images,source,streamingBehavior)
  handled → return；transform → 用新 text/images
/skill:name 扩展 → /template 参数替换
busy？→ _queueSteer / _queueFollowUp → queued return
校验 model 和 configured auth
await _startRun({messageType:"user",prompt:expandedText,images})
```

input handlers 按注册顺序 await，transform 链式传给下一 handler，handled 短路；普通 input hook 异常报告后继续。skill 从已发现列表查文件、同步读正文、去 frontmatter，包进带 name/location/baseDir 的 `<skill>` 文本；未知 skill 保留原文。template 查名字并 `parseCommandArgs → substituteArgs`（支持位置/全体参数），不是任意 slash 命令都执行代码。扩展 command 优先 input hook、skill、template，即使 streaming 仍可即时执行。[prompt 全分支](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session.ts#L2058-L2201)、[input emitter→registered handlers](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/extensions/runner.ts#L1525-L1563)、[template 替换](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/prompt-templates.ts#L309-L324)。

### 2.3 附件的两个入口不能混淆

CLI `@file` 由 args 放入 `fileArgs`，main `prepareInitialMessage → await processFileArguments`：文本读成 `<file name="absolutePath">正文</file>`；支持图片读二进制并 processImage，返回 `ImageContent{type:"image",mimeType,data}` 与文字引用。main 暂禁 resize，session 在 `before_agent_start` 后按最终模型规范化。stdin、fileText、第一条 CLI message 经 `buildInitialMessage` 合成，剩下 CLI messages 逐条 prompt。

TUI 剪贴板图片则写临时图片文件，把**路径字符串插入编辑器**；普通 Enter 的 `session.prompt(userInput)` 没传 images，也没有调用 processFileArguments。不能照搬 CLI 的 `@file` 规则说“每条 TUI 路径自动成为附件”。此时通常由模型调用 read 读取路径，或由 input extension 自行变换。SDK/RPC 可以显式传 images。[CLI 附件 caller](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/main.ts#L211-L229)、[file reader](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/cli/file-processor.ts#L25-L87)、[TUI paste](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/modes/interactive/interactive-mode.ts#L3153-L3190)。

## 3. 一次普通输入成为首个 provider 请求

### 3.1 先锁定“busy”，再跑可等待的 hooks

`_startRun` 在 await `_prepareRun` **之前**设 `_isAgentRunActive=true`，防止 `before_agent_start` 尚在等待时第二输入开另一轮。`_prepareRun` 先检查上次 assistant 是否需要 compaction，再 `await runner.emitBeforeAgentStart(trigger,baseOptions)`。handler 可追加 custom message、修改结构化 prompt options/tool selection、返回整段 forced systemPrompt。runner 逐个 await，后一个看前一个改后的 options。

接着才规范化图片并造 `UserMessage{role:"user",content:[TextContent,...ImageContent],timestamp}`；在用户消息后插 pending nextTurn messages 和 hook messages；`_preparePromptAndToolLoadout` 设置真正可执行工具，比较当前 transcript 的 system sections 与新 sections，若有变更把一个 system patch unshift 到这一批输入前。随后 `_startRun → await agent.prompt(messages)`。[run 准备与 await](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session.ts#L1832-L1943)、[before_agent_start 迭代](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/extensions/runner.ts#L1427-L1476)。

普通 prompt 不是把固定 system 字符串永久赋给 Agent：`_rebuildSystemPrompt` 收集 cwd、skills/contextFiles、custom/append prompt、tool snippets/guidelines；`buildSystemPromptSections` 输出 preamble、tools、rules、docs、addendum、project_context、skills、cwd 和 custom sections。自定义 SYSTEM 替换默认 preamble/tools/rules/docs 部分，但不自动消除随后加入的 context/skills/cwd。skill 正常只提供目录级描述/读取提示；完整正文是 `/skill:` 的另一条输入变换。section diff 成为 transcript system message，可落盘、回放；tool declaration delta 则由 agent-core 在请求前声明。forced prompt 是 request-only projection，不覆盖原始已存 sections。[prompt sections](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/system-prompt.ts#L128-L204)、[loadout 与投影](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session.ts#L1705-L1806)。

### 3.2 Agent 到 agent-core loop 的实际接线

`Agent.prompt` 拒绝已有 activeRun，normalize 输入后 `runPromptMessages → runWithLifecycle`。后者创建 AbortController/idle promise，设 isStreaming；闭包调用 `runAgentLoop(messages,createContextSnapshot(),createLoopConfig(),event=>processEvents(event),signal,streamFunction)`，**await 整轮**。snapshot 是 messages/tools 浅拷贝；config 捕获 model/reasoning 和 hooks、两种 queue drain callback。

`runAgentLoop` 合并输入前先 `declareToolChanges`：从 transcript replay 得已声明工具，与可执行 context.tools 比较，产生 toolsAdded/toolsRemoved，合并到 pending system 或插在首个非 system 前；被持久化的 declaration 没有 execute 函数。然后按顺序 await `agent_start → turn_start → 每个初始消息 message_start/message_end`，再进 `runLoop`。所以新 user message 的写入发生于请求之前，而非等模型回答以后。[Agent→loop](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/agent/src/agent.ts#L371-L526)、[初始事件](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/agent/src/agent-loop.ts#L102-L125)、[declaration diff](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/agent/src/agent-loop.ts#L323-L374)。

### 3.3 请求前 hook 与上下文投影的精确次序

loop 开始先 drain steering；必要时 emit/persist queued messages；每次请求：

1. `await config.prepareRequest(request,signal)`。AgentSession 安装的 callback 从 **SessionManager.buildSessionProjection()** 重建 canonical messages，取当前 executable tools/model/thinking；若 virtual selection，再 `ModelRuntime.resolveModel(reason=user|continuation|retry)`，可记录路由 state entry、按物理模型 limits compact；物理模型主线直接返回。
2. `streamAssistantResponse` 调 `await transformContext(messages,signal)`。SDK 最初绑定 `runner.emitContext`；AgentSession 外包 hidden declarations projection，再外包 forced-prompt projection，实际执行次序是 extension context → hidden declarations → forced head。
3. `emitContext` 先 structuredClone；普通 `context` handler 只见非 system conversation，返回列表后恢复 system state；然后 `context_with_system` 看完整 transcript，输出直接使用。它们是请求变换，不自动改写 SessionManager。
4. `await convertToLlm` 将 custom/bashExecution/branchSummary/compactionSummary 转成 provider 可接收 role；`!!` bash 被过滤。SDK 的防御层动态 blockImages 设置替图片为占位文本。
5. `normalizeContext({messages:llmMessages})` 生成 TranscriptContext；调用 injected `streamFunction(model,context,{...config,apiKey,signal})`。默认 SDK 路线真正鉴权在 ModelRuntime，而不是一个总能解析 token 的 Agent.getApiKey。

证据：[prepareRequest 绑定](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session.ts#L788-L844)、[loop 调用请求 hook](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/agent/src/agent-loop.ts#L219-L242)、[context 转换到 streamFn](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/agent/src/agent-loop.ts#L381-L407)、[context 两阶段](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/extensions/runner.ts#L1300-L1363)。

## 4. 模型、provider、auth 到 Anthropic wire

### 4.1 选择与鉴权不是同一个时刻

CLI buildSessionOptions 可显式指定 model/provider/scoped models；SDK 无显式 model 时先恢复 branch selection（且 configured auth），再 findInitialModel：settings default（有 auth）→ available snapshot 的 provider 默认→首个可用。thinking 单独恢复/选择，再 clamp。没有模型时 interactive 可以启动用于设置/login，但 prompt 会报错；print/RPC 等非 interactive 在 main 就拒绝无模型。[SDK 选择](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/sdk.ts#L210-L288)、[fallback](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/model-resolver.ts#L543-L609)。

每次实际请求的闭包链：

```text
agent-loop streamFunction
→ SDK streamFn(model,context,options)
  → buildRequestOptions(timeout/retries/header transform)
  → modelRuntime.streamSimple(...)
    → lazyStream(async setup)
      → await ModelRuntime.prepareRequest
        → get provider by model.provider
        → await getAuth(model,{apiKey,env,signal})
        → merge auth+request headers → await transformHeaders
        → apply auth baseUrl/env/key
      → provider.streamSimple(prepared.model,transcript,prepared.options)
```

`ModelRuntime.create` 组合 auth.json 的 RuntimeCredentials、models.json 配置、models-store、本地 builtin provider catalog/overlay。`getAuth → Models.getAuth → resolveProviderAuth`：显式 API key override 优先，否则已存 credential owns provider；存在 stored OAuth 就走 OAuth，不在 refresh 失败时偷偷回退 env。将过期 token 在 credential-store modify 锁下 refresh 并持久化；调用者 abort 可结束等待，但已开始 refresh 仍完成保存以免丢失轮转后的 refresh token。没有 stored 才走 ambient auth。Anthropic resolver 中 stored key→`ANTHROPIC_AUTH_TOKEN` header→OAuth token env/API key env→workload identity federation。[ModelRuntime 请求](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/model-runtime.ts#L660-L748)、[auth dispatch](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/models.ts#L749-L765)、[auth 优先级/refresh](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/auth/resolve.ts#L28-L204)、[Anthropic auth](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/providers/anthropic.ts#L19-L89)。

SDK `transformHeaders` 加 attribution 后调 `before_provider_headers`；`onPayload` 调 `before_provider_request`；`onResponse` 调 `after_provider_response`；`onProviderStreamEvent` 调 `provider_stream_event`。这些 closure 都从 extensionRunnerRef 取当前 runner，reload 不需要重装所有闭包。[这些 hook 的定义与注入点](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/sdk.ts#L338-L445)。

### 4.2 provider object 真的怎样落到 encoder

`anthropicProvider()` 调 `createProvider({id:"anthropic",api:anthropicMessagesApi(),...})`；`createProvider` 的 `streamSimple` callback 通过单 API 或 `model.api` 查 implementation，然后执行其 streamSimple。`anthropicMessagesApi → lazyApi(()=>import("./anthropic-messages.ts"))`；lazyApi 用 lazyStream 等模块加载并转发内部 stream。此处动态加载发生于首次请求，而非 agent-loop 自己 switch 所有 provider。[provider wiring](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/models.ts#L1047-L1131)、[Anthropic lazy binding](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/api/anthropic-messages.lazy.ts#L1-L4)、[lazy forwarding](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/api/lazy.ts#L31-L79)。

API `streamSimple` 把通用 reasoning 映射为 adaptive effort 或 token budget，调整 maxTokens，然后调本文件 `stream`。`stream` 返回 AssistantMessageEventStream，后台 async IIFE 做网络工作。先 `resolveTranscript`：不支持 mid-conversation system 的模型 collapse system patches；支持者保留。不是所有模型看到相同的“system 消息数组”。

`buildParams` 在本例产生 `MessageCreateParamsStreaming`：

- model.id、messages、max_tokens、stream:true、betas；初始 system text 放 params.system。
- user text 清理 surrogate；图片变 Anthropic base64 source；assistant 的 toolCall 变 `tool_use{id,name,input}`；连续 ToolResultMessage 合成一个 role:user 的 `tool_result[]`。
- 后续 system update 暂存到下一 assistant 前/末尾，防止插进 `tool_use → tool_result` 配对之间。
- tools schema 来自 transcript replay：有原生 mid-conversation tool changes 且初始 tools 非空时，固定初始工具+deferred placeholder，后续发 tool_addition/removal；否则每次发当前 tools。
- OAuth 分支加 Claude Code identity、工具名映射；标准 API-key 主线不加这一 identity。
- thinking 与 temperature 的兼容规则、cache_control、tool_choice 在这里编码，而不是 UI 直接拼 JSON。

随后 `await onPayload(params,model)` 可替换 payload，仍强制 stream:true；`retryProviderRequest(() => client.beta.messages.create(params,requestOptions).asResponse(),...)` 真正发请求。SDK request maxRetries 设 0，让外层 provider retry 管理；strict-prefer tools 被特定 400 grammar/tool-limit 错误拒绝才降级重建，不在已开始流后降级。[reasoning 映射](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/api/anthropic-messages.ts#L961-L1008)、[buildParams](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/api/anthropic-messages.ts#L1157-L1322)、[消息编码](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/api/anthropic-messages.ts#L1330-L1556)、[请求发送](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/api/anthropic-messages.ts#L627-L690)。

### 4.3 网络流被归约三次，不是 UI 直接读 SSE

1. Anthropic transport 自行读 Response.body 的 SSE；iterateAnthropicEvents 过滤事件名、JSON repair parse，记 start/stop，缺 message_stop 报错。拿到 HTTP response 先 await after_provider_response，再 push `start`。每个 raw event 先 await provider_stream_event hook。
2. API 维护单个可变 `output:AssistantMessage`。message_start 填 responseId/model/usage；content_block_start 建 text/thinking/toolCall block；delta 按 index 累加 text/thinking 或 partialJson（增量 parse arguments）；block_stop 最终 parseToolCallArguments 并删除 scratch 字段；message_delta 映射 stop reason、usage、cost。流正常结束 push done；缺 stop reason/网络错/abort 则保留可用 partial、清 scratch、push error，stopReason 为 error 或 aborted。
3. agent-loop `for await response` 将 start/delta/end 映成 message_start/message_update/message_end。final `await response.result()` 取得终态，替换 loop context 内 partial。Agent.processEvents 再把 finalized message push 进 Agent.state，随后 await 内部 listener。Session/UI 此时才看到应用事件。

`EventStream.push` 是同步入 FIFO/唤醒等待 consumer，**不是 await 消费者**；因此 provider 读取端的 await raw hook 与 agent listener await 都存在，但不能据此宣称网络对 UI 有端到端反压。partial payload 含共享可变对象，浅拷贝 message 也不是深快照。[SSE 与 producer reducer](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/api/anthropic-messages.ts#L530-L569)、[增量归约](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/api/anthropic-messages.ts#L690-L929)、[FIFO stream](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/utils/event-stream.ts#L25-L96)、[loop reducer](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/agent/src/agent-loop.ts#L414-L468)。

## 5. 分支 A：纯回答怎样回屏、落盘、完成

假设 provider 返回普通 text + stop，无工具、无新输入、无 hook 要求 continuation：

```text
终端 Enter
  → idle getUserInput resolve
  → await session.prompt
    → _prepareRun → await agent.prompt
      → user message_start/end（扩展→UI→JSONL）
      → prepareRequest → context transforms → provider wire
      ← provider start/text_delta/done
      → assistant message_start/update/end（扩展→UI→JSONL）
      → finishTurn boundary → turn_end
      → steering empty → followUp empty → agent_end
    ← Agent.finishRun 清 activeRun/isStreaming
    → _handlePostAgentRun（retry/compaction/queued 检查）
    → agent_before_settle boundary（没有继续请求）
    → agent_settled → deferred actions → idle promise resolve
  ← session.prompt resolve
→ run while 再 await getUserInput
```

这里每一个反向箭头都有具体订阅关系：AgentSession 构造 `agent.subscribe(_handleAgentEvent)`；Agent `processEvents` 先归约自身状态，再逐个 **await** listeners。Session `_handleAgentEvent` 先 `await _emitExtensionEvent(event)`，再 `_emit(event)`；UI 经 `subscribeToAgent` 注册 `async event => await handleEvent(event)`。但 Session `_emit` 实现是 `for (const l of listeners) l(event)`，**没有 await UI Promise**。所以严格说是“UI 回调被调用先于持久化”，不保证每次物理终端绘制完成早于磁盘写入。[Agent reducer 与 await](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/agent/src/agent.ts#L559-L612)、[Session public dispatch](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session.ts#L1040-L1043)、[Session event 顺序](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session.ts#L1104-L1199)、[UI 注册](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/modes/interactive/interactive-mode.ts#L3400-L3404)。

`message_end` extension 可返回 replacement；session 原地替换 finalized message 对象，保证 Agent.state、后续事件、即将 append 的同一对象一致。之后才 `sessionManager.appendMessage(event.message)`（custom 用 appendCustomMessageEntry）。消息 **delta 不逐块持久化**。[replacement 与 persistence](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session.ts#L1271-L1337)。

appendMessage 创建 `{type:"message",id,parentId:leafId,timestamp,message}`；`_appendEntry` 更新 fileEntries/byId/leafId，再 `_persist`。新会话 setup entries 留在内存，直到首个 user 或 assistant message 才 `openSync(file,"wx")` 写整个已有 entries；后续 `appendFileSync(JSON.stringify(entry)+"\n")`。因此首个 user 已有恢复记录，即使首轮未答完；然而没有逐 delta checkpoint，也没有在这个写入函数里做 fsync/工具事务。[JSONL 写点](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/session-manager.ts#L1160-L1213)。

UI 的状态映射：user message_start 添加 UserMessageComponent；assistant start 新建 streaming AssistantMessageComponent；每个 update 调 updateContent 并更新 partial tool args；message_end 切非 streaming render、显示 aborted/error、清 streaming 引用；工具事件按 callId 更新 ToolExecutionComponent；agent_end 清 working indicator。`ui.requestRender` 另经渲染调度，而非每个 token 直接 stdout write。终态 `agent_settled` 才检查待关闭请求。[UI reduce](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/modes/interactive/interactive-mode.ts#L3500-L3670)。


**最后一跳是终端字节，而非只更新组件。** InteractiveMode 构造 `createInteractiveTui(...)`，`ui` 是随 renderer 替换而转发调用的 Proxy；factory 用 `options.terminal ?? new ProcessTerminal()`，regular 选 TuiMainScreen，fullscreen 选 TuiAltScreen。因此 `ui.requestRender()` 实际落到 TuiBase：先用 renderRequested 去重，`process.nextTick(() => scheduleRender())`，再按 16 ms 最小间隔设 timer 调 `doRender()`，不是等待 stdout drain 的 Promise。[renderer 选择与转发](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/modes/interactive/tui-renderer.ts#L19-L80)、[实际构造](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/modes/interactive/interactive-mode.ts#L622-L631)、[渲染调度](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/tui/src/tui.ts#L1001-L1054)。

regular 的 `TuiMainScreen.doRender → this.render(width) → Container.render → child.render(width)` 把当前组件树变成 `string[]`，叠加 overlay、提取光标、比较上一帧；full redraw 和差量分支均以 `new BoundedTerminalWriter(data => this.terminal.write(data))` 输出 ANSI 同步显示/光标/文本，`flush()` 将剩余块交 callback。最终 `ProcessTerminal.write(data) { process.stdout.write(data); }` 把字节交终端；未等待 write 回调或 drain，所以这里证明的是提交显示字节，不是用户屏幕已绘制的确认。fullscreen 则 `renderLayoutFrame(...)` 产出 viewport lines，比较 previousScreen，拼 ANSI buffer 后同样 `terminal.write(buffer)`。这也说明模型 delta、组件更新、物理绘帧不是一对一。[Container 递归 render](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/tui/src/tui.ts#L405-L413)、[main-screen 帧与输出](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/tui/src/tui-main-screen.ts#L247-L304)、[差量输出](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/tui/src/tui-main-screen.ts#L460-L599)、[writer flush](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/tui/src/tui-main-screen.ts#L18-L69)、[fullscreen 帧](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/tui/src/tui-alt-screen.ts#L1679-L1785)、[stdout 终点](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/tui/src/terminal.ts#L521-L523)。

完成有三个层次，不应混用：

- provider done：一次 LLM request 完成，可能带 tool calls。
- agent_end：一次 agent-core loop 不再发事件；Agent 仍等其 awaited listeners 完成才 finishRun。Session 还可能 retry、compact、继续。
- agent_settled/idle：Session `_startRun` 的 post-run 与 before-settle 已结束；但 settled handler 中提交的 prompt 被 deferred，再执行后才 resolve idle wait。不能把第一个 agent_end 当整个用户任务结束。[session 收尾](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session.ts#L1079-L1100)、[post-run/before-settle](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session.ts#L1945-L2008)。

## 6. 分支 B：一次真实 `read` 工具回环到底

例输入“读 README.md 的前 20 行并概括”，假定第一响应包含 `tool_use {id:"call_1",name:"read",input:{path:"README.md",limit:20}}`。它不在 content_block_delta 时执行：API 此时仅更新 arguments 预览；直到完整 assistant message_end 才由 loop 取 `message.content.filter(type==="toolCall")`。

### 6.1 tool declaration 如何连到真正实现

AgentSession `_buildRuntime → createAllToolDefinitions(cwd,options)` 的 read 项是 `createReadToolDefinition(cwd,readOptions)`；`_refreshToolRegistry` 用 `wrapRegisteredTools` 包 builtin 和 extensions，后者可按同名覆盖；最后 `_applyToolLoadout` 设 Agent.state.tools。`wrapRegisteredTool → wrapToolDefinition` 的 execute callback 直接调 `definition.execute(toolCallId,params,signal,onUpdate,runner.createToolContext(...))`。模型收到的只有 schema，执行器则持有这些闭包，二者通过 tool name 对应。[tool registry](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session.ts#L3576-L3623)、[builtin definition factory](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/tools/index.ts#L182-L192)、[registered wrapper](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/extensions/wrapper.ts#L13-L27)、[execute 转交](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/tools/tool-definition-wrapper.ts#L8-L29)。

### 6.2 scheduler、validation、拦截次序

默认 `Agent.toolExecution = "parallel"`。批内若任一已知 tool.executionMode 是 sequential，或全局设置 sequential，则**整批串行**。parallel 不是一发现 call 就开始：先按生成顺序 emit start 并 await prepareToolCall（验证与 before hook），收集执行闭包；然后 Promise.all 启动 prepared calls。各 tool_execution_end 可按完成顺序出现，但 ToolResultMessage 是等 Promise.all 后按原始 call 顺序 emit/persist。这保留下一请求的工具结果排列。[调度分支与并行实现](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/agent/src/agent-loop.ts#L508-L659)。

`prepareToolCall`：用 name 查 context.tools→可选 prepareArguments→`validateToolArguments`→await beforeToolCall→abort 检查→prepared/immediate。validator clone 参数，处理 optional nulls/type conversion，用 schema 检查；存在 argumentsError 直接失败。未知工具、参数错误、hook block 变 isError tool result；不抛掉整轮。**验证先于 `tool_call` extension**。[准备器](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/agent/src/agent-loop.ts#L708-L776)、[验证器](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/utils/validation.ts#L317-L352)。

Session 在构造时实际绑定 `agent.beforeToolCall=(context)=>_beforeToolCall(context)`，后者发 `runner.emitToolCall({toolName,toolCallId,input:validatedArgs})`。runner 依注册顺序 await，首个 block 短路；异常在此路径阻止执行。`afterToolCall` 发 tool_result hook，可改 content/details/isError/usage 等，再按模型规范化结果图片。被准备阶段立即阻断的工具不走真实 execute，也不走正常 after-execute finalize 路径。[绑定及结果 hook](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session.ts#L645-L724)、[tool_call runner](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/extensions/runner.ts#L1249-L1266)。

### 6.3 `read` 从 execute 到操作系统，再回工具结果

实际调用而非名称列表：

```ts
// agent-loop.ts:832-840
const result = await prepared.tool.execute(
  prepared.toolCall.id, prepared.args as never, signal, partialResult => { ... }
);
// wrapper → read.ts:124-155，选择本例文本分支
const absolutePath = await resolveReadPathAsync(path, ctx?.cwd || cwd);
await ops.access(absolutePath);
const mimeType = await ops.detectImageMimeType?.(absolutePath);
const buffer = await ops.readFile(absolutePath);
```

默认 ops 在 read.ts:57-60 直接绑定 `fs/promises.readFile`、`access(...,R_OK)`、图片 MIME 探测。path-utils 先相对 cwd/`~` 等 normalize，支持 screenshot Unicode 变体；不是“只能读 cwd 内”的 sandbox 检查。文本转 utf8→split lines→offset 1-based 转 0-based→limit slice→truncateHead（默认行/字节上限）→文本与继续 offset 提示；返回 `{content:[{type:"text",text}],details,structuredContent}`。图片另读 Buffer→processImage→base64 image result；这才是 TUI 图片路径进入模型图片内容的一条实际路径。Abort listener reject 工具 Promise，read IIFE 在多个 await 后检查 aborted；不代表底层已经提交的 fs read 被操作系统撤销。[完整 read execute](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/tools/read.ts#L48-L216)、[path resolve](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/tools/path-utils.ts#L40-L117)。

executePreparedToolCall 捕获工具异常成 error result；收集 onUpdate 产生的事件 Promise，结束前 await Promise.all(updateEvents)，拒绝晚到 update；finalizeExecutedToolCall 再 await afterToolCall，可改结果。最后 emit tool_execution_end，创建 ToolResultMessage，emit message_start/end，于是 Session 的同一 persistence callback 将工具结果写 JSONL。`structuredContent` 可供程序工具调用使用，但这个 ToolResultMessage constructor 写的是 content/details/usage/isError/duration，并非把全部内部结果原样发送模型。[执行与 finalize](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/agent/src/agent-loop.ts#L821-L949)。

### 6.4 下一次请求为何真的带结果

loop 把 toolResults 加到 currentContext/newMessages，await finishTurn boundary，emit turn_end；hasMoreToolCalls 为 true（除非本批**所有** finalized result.terminate===true）。进入下一 inner iteration，`prepareNextTurnWithContext` 是 Session 注册的 callback：从持久化 projection 更新上下文、检查阈值 compaction、刷新当前模型/thinking/tool loadout、生成新的 system patch；然后处理 queued steering，才 prepareRequest/stream。下一 Anthropic encoder 会把上一 assistant 的 toolCall 编成 tool_use、已存 read ToolResultMessage 编成 user/tool_result，发送第二 HTTP 请求。若第二响应只有文本，按分支 A 收尾。[loop 回环](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/agent/src/agent-loop.ts#L258-L320)、[next-turn callback](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session.ts#L899-L932)。

重要异常：stopReason=length 且含 tool calls 时，loop 调 `failToolCallsFromTruncatedMessage`，**全部不执行**，生成 error toolResults，让后续模型重发完整参数。即使 JSON salvage 刚好能解析，也不信截断参数。error/aborted 则走 finishTurn→turn_end→agent_end，跳过工具批。`finishTurn.action=end` 优先终止；action=continue 只有在没有自然 tools/steering/followUp 下一轮时，才补一次 context-only 请求。[length/error/continuation 分支](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/agent/src/agent-loop.ts#L245-L320)、[截断工具错误生成](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/agent/src/agent-loop.ts#L471-L502)。

附带边界：同文件 write/edit 有独立 `withFileMutationQueue` 按 realpath 序列化，不应把“默认 parallel”解释成同文件突变完全无序；但它不是全局 durable transaction。嵌套 `ctx.executeTool` 通过 agent-core `runToolCall` 复用验证/hooks，Session 记录 nested calls/usage；MCP、codemode 在本稿只追到这条注册/嵌套执行边界，不假称已经逐个协议实现追完。[文件队列](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/tools/file-mutation-queue.ts#L28-L61)、[嵌套调用通道](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/agent/src/agent-loop.ts#L790-L818)。

## 7. 分支 C：忙时第二输入、取消与重试

### 7.1 Enter 的 steer 与 Alt+Enter 的 followUp

模型还在流式响应/工具执行时，正式 onSubmit 发现 `session.isStreaming`，直接 prompt(...steer)。同一文本仍先扩展 command/input/skill/template，再进入 `_queueSteer`：Session `_steeringMessages.push(text)` 发 queue_update 给 UI；Agent.steer enqueue 一个 UserMessage。这里**没有 message_end，因此没有 JSONL append**。真正消费是在 loop 的请求边界 emit message_start/end 时；Session 收到 user message_start 先从展示用文本队列移除，再通知 UI。

Alt+Enter 的 app action 到 `handleFollowUp`，busy 则 prompt(...followUp)；idle 则复用 onSubmit。Agent 持有两个独立 PendingMessageQueue，默认各 `one-at-a-time`；`all` 会一次 drain 全部。

```text
第一请求正在返回 toolCall
第二次 Enter → steer queue（仅内存/UI queue_update）
第一 assistant 完成 → 本批 tools 全部结束/结果落盘
→ finishTurn/turn_end → drain steering
→ next-turn prepare → 第二 user message_start/end（此时才写盘）
→ 同一 loop 下一 LLM request
```

steer **不**中途撤销已开始的工具批。本提交轮询点在工具批之后；和“steer 一来就跳过剩余 tools”的其他版本语义不同。followUp 只有 inner loop 无更多 tools/steering 时外层才 drain，所以它等 agent 原本要停的时候，但仍可在同一个 agent-core run 内执行。[queue 实现/模式](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/agent/src/agent.ts#L146-L176)、[Session 入队](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session.ts#L2268-L2293)、[UI followUp](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/modes/interactive/interactive-mode.ts#L4487-L4516)、[queue drain 的位置](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/agent/src/agent-loop.ts#L175-L207)。

### 7.2 Escape 是主动 abort，不是 steering

CustomEditor 的 app.interrupt handler 只有 autocomplete 未显示时交给动态 onEscape。busy 的默认 handler 调 `restoreQueuedMessagesToEditor({abort:true})`：clear queues、把未发 steer/followUp 拼回编辑器，再 `void session.abort()`，UI 不 await。这保留用户待发文字，避免取消后丢失仅在内存里的输入。

Session.abort 标记 run abort requested，abort retry/compaction/branch summary controllers，再 `agent.abort()`，await session idle。Agent 把 activeRun.signal abort，信号沿 stream options/execute 传入 provider 与工具。provider 将 partial 结成 aborted assistant；工具可 reject 成 toolResult error。若 abort 在 before_agent_start 时发生，尚无 Agent activeRun，Session 记标志，后续 agent_start callback 才 `agent.abort()`。所以“按下 Esc 的瞬间已完成全部取消”是不成立的。[Escape callback](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/modes/interactive/interactive-mode.ts#L3067-L3095)、[恢复队列与 abort](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/modes/interactive/interactive-mode.ts#L4754-L4771)、[Session abort](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session.ts#L2461-L2481)。

parallel 工具已启动后依各工具的 signal 配合结束，不能保证副作用回滚；serial 在每个结果后检查 aborted 并停止该批。Agent.loop/provider 的 error/aborted 消息仍能落盘，正常 shutdown/replacement await 它们结束；进程被硬杀则不能从 JavaScript finally 推定已写完。

### 7.3 两层 retry 和一次 compact-and-retry

provider 请求层 retry 围绕 HTTP 请求（上述 Anthropic retryProviderRequest）；Session 层 retry 则在一次 agent_end 后 `_handlePostAgentRun` 检查失败 assistant。context overflow 被排除出普通 retry。`_prepareRetry` 取 settings，递增 attempt（默认启用、最多 3 次、baseDelay 2000ms），emit auto_retry_start，`_omitRecoveryAttempt` 追加 `context_edit(targetId,null)`，**保留原始失败记录，但从未来模型投影持久地省略**；abortable sleep 后返回 true，`_startRun` 调 `agent.continue()` 继续原来的 user/tool-result 尾部。成功 assistant message_end 重置 attempt；耗尽或取消发 auto_retry_end。重试并不是在内存 pop 错误后遗忘失败历史。[retry 分支](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session.ts#L3735-L3839)、[持久省略](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session.ts#L1241-L1257)、[默认设置](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/settings-defaults.ts#L4-L26)。

compaction 有三种不同入口：

- 下次 user run 前 `_prepareRun` 检查上个 assistant（含此前 abort）；多工具回环的 next-turn callback 在下个 assistant 前按 projection 检查阈值。
- `/compact → session.compact` 先 await abort，再 prepareCompaction→session_before_compact→默认 summarizer 或扩展结果→appendCompaction→刷新 projection；**手工压缩不续跑被中断 turn**。
- post-run `_checkCompaction` 发现同一模型的 overflow/recoverable length：若已经成功 stop，只 compact 不重答；失败则先 context_edit 省略该 assistant 和对应 toolResults，再 auto compact，最多一次 compact-and-retry，防止无限恢复。普通 threshold compact 也不重答已完成的答案，除非有排队消息要消费。

压缩不是剪 JSONL：`prepareCompaction` 从 canonical projection 选 cut point/firstKeptEntryId、history 与可能的 turn prefix；`compact` 为 history 与必要 prefix 生成摘要；`generateSummaryWithUsage` 把旧消息序列化成 `<conversation>` 文本，与 previous-summary 合成 standalone 请求。`completeSummarization` 用同一个 injected streamFn，但独立 routing sessionId、cacheRetention:none、专用 retry；不经过主 Agent 的 tool loop，若摘要试图 toolCall 或 length 截断则拒绝存 checkpoint。结果 appendCompaction，重建 messages，emit session_compact/compaction_end。原始条目仍在文件里。[手工入口](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session.ts#L2794-L2914)、[自动判断](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session.ts#L2977-L3114)、[auto commit](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session.ts#L3127-L3273)、[summary provider call](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/compaction/compaction.ts#L619-L765)、[切分/合并](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/compaction/compaction.ts#L872-L1070)。

compaction 期间 TUI 对普通输入另设 compaction queue，而 extension commands 仍立即 prompt；Session.prompt 对手工 compaction 有拒绝 guard。这是 UI 适配层额外队列，不是 Agent.steer 自动支持所有 compaction 状态。

## 8. 分支 D：恢复已有会话、树内跳转与新文件 fork

### 8.1 恢复的是 transcript，不是中断指令的程序计数器

启动 `--session/--resume/--continue` 或 TUI `/resume` 选定 session file 后，SessionManager 读 JSONL、迁移旧格式、建立 byId，leafId 初始化为文件最后一条非 header entry。`buildSessionPath` 从 leaf 按 parentId 回根后 reverse；`buildContextEntries` 找路径上最新 compaction，以 compaction checkpoint/summary + firstKept 之后保留尾部 + 后续 entries 投影；`context_edit replacement:null` 从 projection 省略目标，replacement content 则替换模型可见内容。custom state entries 不自动成为 LLM messages，custom_message 会。[加载与 leaf](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/session-manager.ts#L1029-L1121)、[树与投影](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/session-manager.ts#L390-L582)。

SDK 再用这些 messages 建 Agent，恢复 model/thinking、从 system declarations 恢复可用工具。恢复后 UI render entries，主循环等新输入；没有“发现上次 read 未结束便恢复它”的 tool-task scheduler。甚至先前第二条未消费 steer/followUp 本来只在内存，硬重启不会从 JSONL 还原。`read` 已完成的 filesystem 操作也不会因重建 transcript 自动补跑。本结论限 classic；不能外推 Durable。

### 8.2 TUI `/resume` 真正替换 runtime 的时序

```text
用户选择 sessionPath
→ UI runtimeHost.switchSession(sessionPath,...)
→ await session_before_switch（可 cancel）
→ SessionManager.open + 检查目标 cwd
→ await teardownCurrent
    → await oldSession.abort()（旧 partial/tool results 收尾写旧文件）
    → session_shutdown → UI beforeInvalidate callback → oldSession.dispose()
→ await createRuntime({target cwd, target manager, session_start reason:"resume"})
→ apply 新 session/services
→ await rebind callback
    → 取消旧 UI subscription → bind 新 extensions → subscribe 新 session →重建 UI
→ 后续 Enter 使用新 session
```

Runtime 的 callback 注册来自 InteractiveMode constructor 的 setBeforeSessionInvalidate/setRebindSession；不是 runtime 任意猜测 UI 更新。由于 factory 用目标 cwd 重建 services，目标目录的 trust/settings/providers/resources 重新生效。[runtime switch](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session-runtime.ts#L167-L223)、[UI callback 注册](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/modes/interactive/interactive-mode.ts#L610-L625)、[重新绑定](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/modes/interactive/interactive-mode.ts#L2090-L2115)。

### 8.3 `/tree` 同文件 branch 与 `/fork` 新文件的区别

`/tree` selector callback 调 `session.navigateTree(entryId,{summarize,...})`。Session 不允许在 streaming/compacting 中直接 navigate；UI 可以先 abort。它算 old leaf 到 common ancestor 的弃用路径，发 session_before_tree；可取消、提供 summary、改摘要参数。需要摘要时用 generateBranchSummary+同一 streamFn，而不是主 Agent prompt。

选 user/custom message：新 leaf 是它的 parent，把该消息文字返回给 editor，以便重写；选其他 entry：leaf 就是 target。无 summary 则 `sessionManager.branch(newLeafId)`/resetLeaf；有 summary 则 `branchWithSummary` 先改 leaf，再追加 summary entry。随后刷新 finalized context、恢复工具声明、发 session_tree，UI 重建对话/填编辑器。下次 Enter 新消息的 parentId 指向新 leaf，旧 branch 没删。[导航与摘要](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session.ts#L3994-L4184)、[branch 写法](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/session-manager.ts#L1573-L1624)。

这里一个细节决定恢复语义：`branch()` 本身只改内存 leafId，不写 entry；如果没有 summary/label/新消息等 append，就立即退出，下一次从文件恢复仍从最后持久 entry 建 leaf。不能把“点击了树节点”当作已持久化的 current-branch pointer。

`/fork` 则经 runtimeHost.fork：session_before_fork→选 before/at target；复制该 root-to-leaf 路径到新 SessionManager/文件，建立 parentSession 关系，再 teardown/createRuntime/rebind。它与 `/tree` 的同文件分支不是同一动作。[fork runtime](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session-runtime.ts#L260-L349)、[branch file 构造](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/session-manager.ts#L1627-L1726)。

## 9. 分支覆盖表：主线已走到哪里，哪里只辨认边界

| 分支/条件 | 实际改走的路径 | 本稿覆盖 |
|---|---|---|
| TTY 普通 Enter | Editor→UI Promise→Session→Agent→provider→events→JSONL/UI | 逐跳深入 |
| 无工具纯回答 | inner loop 停→followUp 检查→agent_end→Session settled | 完整时序 |
| 一次 read call | Anthropic tool_use→验证/hooks→fs read→tool_result→第二 HTTP | 完整时序；没有实际运行 |
| builtin slash / extension slash | UI handler / command.handler，提前 return | 分流与优先级；未逐项展开所有 UI command |
| `/skill:` / template / input transform | 顺序文本变换；handled 可短路 | 实现与 emitter/注册机制 |
| CLI @file / TUI pasted image | CLI 直接 images；TUI 文件路径→模型 read | 深入关键差异；未穷尽图片编码器 |
| busy Enter / Alt+Enter | steer / followUp 两队列 | 入队、drain、落盘、显示与取消 |
| multi-tools parallel/sequential | 全批模式选择；parallel 先 prepare 再 Promise.all | scheduler 及事件/结果排序；实际 executor 只深追 read |
| invalid tool/schema/hook block | immediate error result | 执行旁路与返回 loop |
| length+tool calls | 不执行，全部 error toolResults | 明确覆盖 |
| finishTurn end/continue | end 优先；continue 可补 context-only turn | 明确覆盖 |
| provider/API-key/OAuth | ModelRuntime→Provider API dispatch；auth resolve/refresh | Anthropic 深追，OAuth wire 差异有界列出 |
| virtual model | prepareRequest 按 user/retry/continuation route；状态可持久化 | 路由入口与约束；不追用户自定义 router 内部 |
| provider stream failure / abort | partial error/aborted→Session post-run | 覆盖；第三方 SDK内部网络栈未逐行审计 |
| ordinary retry | context_edit omission→backoff→Agent.continue | 完整跨轮时序 |
| manual/threshold/overflow compaction | 独立 summary request→append checkpoint→projection | 完整高层与 summary 调用链；token estimator 算法未穷尽 |
| resume / tree / fork | 重建 runtime / 同文件 leaf / 新文件路径 | 完整关键状态与落盘边界 |
| print/json | runPrintMode bind/subscribe→session.prompt；JSON 模式另装 agent subscriber 等 stdout drain | 入口确认，终端输出分支未深追 |
| RPC | command prompt→Session；单独 subscriber 控制输出 backpressure | 入口确认，完整 JSON-RPC 命令矩阵未审计 |
| MCP/codemode/tool-search/llama builtins | extension factories、registered tools、nested ctx.executeTool | 接入边界确认，协议/QuickJS调度另需专门完整 trace |
| durable | 独立包 API/Harness；当前 CLI factory 无切换 | 明确排除，见兄弟文档 |

其他 provider 的边界不是“和 Anthropic 完全一样”：`createProvider` 允许单一 implementation 或按 model.api dispatch；OpenAI Responses/Completions/Codex、Google/Vertex、Bedrock 等各有独立 API module，wire encoding、thinking、transport（SSE/WebSocket）、retry/error reduction 可以不同。本文证明的是它们共用 classic AgentSession/Agent 的调用合同与 provider dispatch，**只证明 Anthropic 的实际 wire**，未声称所有 provider 分支已逐行穷尽。print/RPC 的直接 Agent subscriber 尤其说明，不应把 TUI 的“public listener 不 await”泛化到所有模式的输出反压。[print 接口](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/modes/print-mode.ts#L106-L136)、[RPC 接口](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/modes/rpc/rpc-mode.ts#L353-L408)。

## 10. 这条链实际保证什么，以及不能据此推出什么

1. **输入与运行解耦**：main loop await 当前 prompt，但终端事件仍接收第二条输入；busy 走 queue，不另开 Agent.prompt。
2. **持久历史与请求视图分离**：JSONL 保留失败与旧分支；context edits/compaction/system patches 决定请求 projection。不是“发给模型的数组就是原文件逐行读取”。
3. **扩展影响真实执行**：input 可短路，before_agent_start 改 run 配置，request context/payload hooks 改请求，tool_call 可阻断，tool_result/message_end 可替换，turn boundary 可影响继续。这些发生在不同 await/commit 边界，不能归成一个笼统 middleware。
4. **完成不是只有 final token**：工具回环、steering、followUp、retry、compaction、before-settle 均可能让用户 prompt 尚未结束；Agent 与 Session 各有自己的 idle。
5. **classic 不是 durable task recovery**：写 finalized messages 不等于保存每个流 delta/工具副作用 checkpoint；UI callback 甚至在 append 前被通知。正常 abort 能收尾，不等于硬崩溃可精确恢复工具执行点。

这份分析以有限但闭合的真实调用链为目标，取舍是深入 Anthropic+read、准确记录多输入/完成/恢复语义，而不是用大量函数名单冒充全仓路径穷尽。
