# definitions：公开装配声明

definitions 描述使用方能够装配什么:channel 定义工厂、配置选项、Tool 与 Conversation 配置、provider/model 声明。公开类型的签名从包根取得,纯声明不依赖具体执行器。

## 架构位置与职责边界

本层是装配面而不是执行面:构造声明可以执行必要的本地校验,文件 I/O、模型请求、Journal、worker 和 session 状态由实际所有者承担。执行侧消费这些声明——[core/execution](../core/execution/README.md) 取 channel 策略、[core/tool](../core/tool/README.md) 取工具合同——但定义层不反向导入整套执行器;工具 schema 固定后,实际派发时仍须检查当前授权。

`channel.ts` 是各 kind 的联合类型,[server](../server/README.md) 与 [session](../session/README.md) 按 `kind` 判别后把收窄后的声明交给对应策略;两种 channel 共用同一套 name 形状、`sampling` 与 `limits` 校验([configOptions.ts](configOptions.ts)),差异只在各自声明的字段与执行语义。

扩展阅读:[arch_example/definitions/README.md](../../../arch_example/definitions/README.md);共同合同:[model-catalog](../../../openspec/specs/model-catalog/spec.md)、[tool-conversations](../../../openspec/specs/tool-conversations/spec.md)、[interactive-channel](../../../openspec/specs/interactive-channel/spec.md)。

## 当前能力

- **generation**:`defineGenerationChannel({name, version, model, instructions, sampling?, limits?, readOutput?})`——无工具单次 channel 声明,可选 `readOutput` 校验业务输出;拒绝声明中的任何未知键(含 `tools`),generation 不获得工具。
- **interactive**:`defineInteractiveChannel({name, version, model, instructions, sampling?, limits?, tools?, delegation?})`——持续主 conversation 的固定配置(model/instructions/sampling/limits);`tools` 是用户工具名的上限(默认空=无用户工具,值须为合法工具名数组,`invalid-channel`),装配时逐名对 server 级注册表解析,未知名由 [server](../server/README.md) 以 `invalid-channel` 拒绝;声明非空 `tools` 或声明 `delegation` 的 channel 额外获得系统 `end`/`read_artifact`(见 [core/tool](../core/tool/README.md))。`limits.timeoutMs` 从每项输入接纳时起算绝对期限;`limits.maxToolCalls` 为每 turn 工具调用数上限(派发前检查,超出 failed/`tool-limit`),generation 的 `limits` 只接受 `timeoutMs`,声明 `maxToolCalls` 即 invalid-limits。`readOutput` 与队列上限字段仍不存在,未知键按 `invalid-channel` 拒绝。
- **delegation**(interactive/workflow 的内嵌声明,见 [delegation.ts](delegation.ts)):`{maxGeneration, maxChildren, targets}`——`maxGeneration` 为非负安全整数(interactive 主 conversation 与 workflow 调查为第 0 代,子项为父代数+1),`maxChildren` 为正安全整数(同 session 内未收尾委派子项的上限),`targets` 是 target 名到普通 conversation 配置(`{model, instructions, sampling?, tools?, end}`)的映射,每项**必须**提供 object 根 `end` schema 否则 `invalid-delegation`;字段集合必须恰好这三个键,缺项、多项、类型不符或 target 配置非法一律 `invalid-delegation`。声明随 session 冻结,四个协调工具名由 [tool.ts](tool.ts) 保留,宿主注册即 `reserved-tool-name`。
- **tool**:`defineTool({name, description, parameters, parse?, execute, toModel?, sources?, replay?})`——宿主工具声明:`name` 按工具名形状校验且保留名(`end`/`read_artifact` 与 F7 起的 `conversation_create`/`conversation_observe`/`conversation_cancel`/`conversation_message`)拒绝(`reserved-tool-name`);`parameters` 为 object 根 JSON Schema(执行时按 [core/tool/schema](../core/tool/README.md) 的受支持子集校验);`parse` 为可选同步参数转换;`execute(args, ToolContext)` 为宿主回调,`ToolContext` 仅携带 `{callRef, name, requestId, turnId}` 身份事实(停止信号与期限由执行层闭包持有,不建通用扩展点);`toModel` 为可选模型投影回调(收证据副本,须返回文本);`sources` 默认 `[]`,随派发授权透传;`replay` 取 `safe`/`unsafe`(默认 `unsafe`,F5 仅持久声明)。
- **workflow**:`defineWorkflowChannel({name, version, execute:{configurations}, initial, advance, readOutput?, delegation?})`——程序控制的单次流程声明。`execute.configurations` 是至少一项的命名配置表,每项 `{model, instructions, sampling?, tools?, end?}`:`model`/`sampling` 按 channel 规则冻结请求,`tools` 是该配置的用户工具名上限(装配时逐名对注册表解析,未知名 `invalid-channel`),`end` 是调查完成候选的 object 根 JSON Schema(`invalid-channel`);`initial(content)` 解析接纳正文为流程 state,`advance(progress, ctx)` 每次推进一个阶段(`WorkflowProgress` 携带 `state`/`saved`/`investigations`/`requests`/`revision`),`readOutput(output, state)` 可选校验最终输出(`invalid-read-output` 拒绝非函数);`delegation` 与 interactive 同形同校验(`parseDelegation`,`invalid-delegation`),声明后该 channel 的调查以第 0 代身份获得四个协调工具并成为委派父级(见 [core/conversation/delegation](../core/conversation/delegation/README.md))。workflow channel 不声明 channel 级 `limits`。
- **loop**:`defineLoopChannel({name, version, intervalMs, execute, initial, advance, readOutput?, delegation?, limits?})`——固定间隔 loop 声明。`intervalMs` 为固定时间点间隔(正安全整数,否则 `invalid-channel`);`execute` 与 workflow **同形同校验**(共享 `readExecute`:至少一项命名配置、逐配置解析 provider/model/工具、`end` schema);`initial(content)` 由服务**每轮**调用一次把固定输入解析为该轮 state(因此轮间不继承任何解析产物);`advance`/`readOutput` 与 workflow 相同;`limits` 只接受 `timeoutMs`(本轮接纳起算的期限)、`maxModelCalls`/`maxToolCalls`(单轮调查的模型轮与工具调用上限),其他键(如交互队列容量)一律 `invalid-limits`;`delegation` 与 workflow 同形同校验。声明随 session 冻结,每轮执行都按同一冻结配置进行。
- **共享选项**:`CHANNEL_NAME` 名形状、`readSampling`(`sampling.maxOutputTokens` 正整数)、`readLimits`(`limits.timeoutMs`/`maxToolCalls`/`maxModelCalls` 正整数,`invalid-limits`)。
- **provider**:`validateProvider(value)` 校验并克隆 provider 声明(id/baseUrl 仅 http(s) 且无凭证或查询串/auth scheme+credentialRef/models 的 id 唯一、`wireModelId`、正整数限额/outputLimitField),`splitModel(model)` 拆分目录身份。`baseUrl` 的取值集合由根 [model-catalog](../../../openspec/specs/model-catalog/spec.md)「baseUrl 的可观察取值集合」规定,`httpUrl` 逐条落地,统一以 `invalid-provider-url`(400)在装配期拒绝:**原始串**判定(先于解析结果)——非字符串;U+0000–U+0020 控制字符与空格;反斜杠、U+007F、U+0080–U+009F、非断空格 U+00A0;非法百分号转义(`%(?![0-9a-fA-F]{2})`);`?`/`#` 出现在任何位置即视为 query 或 fragment(含空形态,如 `https://h/v1?`、`https://h/v1#`);缺 authority(scheme 后必须有非空 `//authority`,覆盖 `http:/example`、`http:h/v1`、`http:///example`);authority 内含任何 `@` 即 userinfo(含空 user,如 `http://@h/`)。解析失败、scheme 非 http/https、越界或非数字端口、不可解析的 IPv6 字面量由解析器判定。以原始串判定是必须的:WHATWG 会把空 query/fragment 解析掉(声明的路径前缀随之丢失)、把空 userinfo 解析成"没有 userinfo"、把首个路径段提升为 host、把 `\` 读作路径分隔符、把 DEL/C1/NBSP 百分号编码,修复后的结果已看不出缺陷。合法 `baseUrl` 原样保留用于地址组合,不做规范化改写;协议层因此不可能拿到一个解析不出 `chat/completions` 的地址(见 [llm/protocol.ts](../llm/protocol.ts))。

未实现:配置选项与候选值、Conversation 声明、credential resolver 声明、队列容量、其余 limits 项。

## 文件

- `channel.ts`:`Channel` 联合类型(`GenerationChannel | InteractiveChannel | WorkflowChannel | LoopChannel`)。
- `configOptions.ts`:`Sampling`/`Limits` 类型、`CHANNEL_NAME` 与 `readSampling`/`readLimits` 共享声明校验。
- `generationChannel.ts`:`GenerationChannel`/`GenerationChannelInput`/`ReadOutput` 声明与 `defineGenerationChannel` 工厂(再导出 `Sampling`/`Limits`)。
- `interactiveChannel.ts`:`InteractiveChannel`/`InteractiveChannelInput` 声明与 `defineInteractiveChannel` 工厂(含 `tools` 上限与内嵌 `delegation` 的读取)。
- `loopChannel.ts`:`LoopChannel`/`LoopChannelInput` 声明与 `defineLoopChannel` 工厂(`intervalMs` 正安全整数、复用 workflow 的 `readExecute`、limits 仅 `timeoutMs`/`maxModelCalls`/`maxToolCalls`、`readOutput` 与内嵌 `delegation` 的读取)。
- `delegation.ts`:`Delegation`/`DelegationInput`/`DelegationBinding` 类型与 `parseDelegation` 校验(边界整数、target 名形状、target 配置与必需的 `end` schema)。
- `workflowChannel.ts`:`WorkflowChannel`/`WorkflowConfiguration`/`WorkflowBinding`/`WorkflowProgress`(loop 轮另带可选 `round`/`schedule`)/`WorkflowAdvance`/`WorkflowInitial`/`WorkflowReadOutput` 类型与 `defineWorkflowChannel` 工厂(命名配置校验、`end` schema 与 `tools` 上限读取、内嵌 `delegation` 的读取,并导出 loop 复用的 `readExecute`/`readConversationConfiguration`)。
- `provider.ts`:`Provider`/`ProviderModel` 类型、`validateProvider` 声明校验(含 `httpUrl` 的 baseUrl 取值集,原始串判定面见 `HIDDEN_BY_PARSING`/`BAD_PERCENT_ESCAPE`/`RAW_AUTHORITY`)、`splitModel` 目录身份拆分。
- `tool.ts`:`ToolDefinition`/`ToolInput`/`ToolContext` 类型、`TOOL_NAME`/`RESERVED_TOOL_NAMES` 与 `defineTool` 工厂。

上一级:[TypeScript README](../../README.md)
