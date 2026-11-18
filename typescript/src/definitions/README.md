# definitions：公开装配声明

definitions 描述使用方能够装配什么:channel 定义工厂、配置选项、Tool 与 Conversation 配置、provider/model 声明。公开类型的签名从包根取得,纯声明不依赖具体执行器。

## 架构位置与职责边界

本层是装配面而不是执行面:
- 构造声明可以执行必要的本地校验,文件 I/O、模型请求、Journal、worker 和 session 状态由实际所有者承担。
- 执行侧消费这些声明——[core/execution](../core/execution/README.md) 取 channel 策略、[core/tool](../core/tool/README.md) 取工具合同——但定义层不反向导入整套执行器;
- 工具 schema 固定后,实际派发时仍须检查当前授权。
- 校验通过后,limits、sampling、configurations、delegation、parameters、sources 等嵌套 JSON 与数组经 `clone` 深拷贝,不保留宿主对象引用;
- 回调函数仍是原引用。

`channel.ts` 是各 kind 的联合类型,[server](../server/README.md) 与 [session](../session/README.md) 按 `kind` 判别后把收窄后的声明交给对应策略;
- 两种 channel 共用同一套 name 形状、`sampling` 与 `limits` 校验([configOptions.ts](configOptions.ts)),差异只在各自声明的字段与执行语义。

扩展阅读:
- [arch_example/definitions/README.md](../../../arch_example/definitions/README.md);
- 共同合同:[model-catalog](../../../openspec/specs/model-catalog/spec.md)、[tool-conversations](../../../openspec/specs/tool-conversations/spec.md)、[interactive-channel](../../../openspec/specs/interactive-channel/spec.md)。

## 当前能力

- **generation**:
  - `defineGenerationChannel({name, version, model, instructions, sampling?, limits?, configuration?, readOutput?})`——无工具单次 channel 声明,可选 `readOutput` 校验业务输出;
  - 拒绝声明中的任何未知键(含 `tools`),generation 不获得工具。
- **interactive**:
  - `defineInteractiveChannel({name, version, model, instructions, sampling?, limits?, tools?, delegation?, configuration?, readOutput?})`——持续主 conversation 的固定配置(model/instructions/sampling/limits);
  - `tools` 是用户工具名的上限(默认空=无用户工具,值须为合法工具名数组,`invalid-channel`),装配时逐名对 server 级注册表解析,未知名由 [server](../server/README.md) 以 `invalid-channel` 拒绝;
  - 声明非空 `tools` 或声明 `delegation` 的 channel 额外获得系统 `end`/`read_artifact`(见 [core/tool](../core/tool/README.md))。
  - `limits.timeoutMs` 从每项输入接纳时起算绝对期限;
  - `limits.maxToolCalls` 为每 turn 工具调用数上限(派发前检查,超出 failed/`tool-limit`);
  - `limits.maxQueuedInputs` 为可省略的正安全整数(1..2^53−1),省略不限,只计尚未纳入 turn 的 queued 输入,不计活动或历史终态;
  - `limits.maxConcurrentTools` 为该 channel 每个普通工具批声明的并发上限(正安全整数,省略时消费者默认1),随原 session 快照固定,不改变本声明层的执行调度。
  - limits 由共享 `readLimits` 复制各标量,修改传入原 limits 对象不会改写声明。
  - generation 的 `limits` 只接受 `timeoutMs`,声明 `maxToolCalls`、`maxQueuedInputs` 或 `maxConcurrentTools` 即 `invalid-limits`;
  - workflow 与 loop 均接受 channel 级 `maxConcurrentTools`,loop 仍拒绝队列容量键。
  - `readOutput` 可校验 `end` 候选或无工具回答,其余未知 channel 键按 `invalid-channel` 拒绝。
- **delegation**
  - (interactive/workflow 的内嵌声明,见 [delegation.ts](delegation.ts)):`{maxGeneration, maxChildren, targets}`——`maxGeneration` 为非负安全整数(interactive 主 conversation 与 workflow 调查为第 0 代,子项为父代数+1),
  - `maxChildren` 为正安全整数(同 session 内未收尾委派子项的上限),
  - `targets` 是 target 名到普通 conversation 配置(`{model, instructions, sampling?, tools?, end}`)的映射,
  - target 的 `tools` 与 workflow 配置同为三态:interactive target 的可继承面是该 channel 已解析工具,
  - workflow/loop target 的继承面是全部注册用户工具;
  - 每项**必须**提供 object 根 `end` schema 否则 `invalid-delegation`;
  - 字段集合必须恰好这三个键,缺项、多项、类型不符或 target 配置非法一律 `invalid-delegation`。
  - 声明随 session 冻结,四个协调工具名由 [tool.ts](tool.ts) 保留,宿主注册即 `reserved-tool-name`。
- **mcp tool**:
  - `defineMcpTools({command, env?, namePrefix?})`——stdio MCP 工具源的惰性声明,不连接。
  - `command` 为非空字符串数组,`env` 省略或为字符串到字符串,`namePrefix` 缺省 `mcp_`(空前缀合法);
  - 形状不符为 `invalid-tool`。
  - 声明期即解析可选 peer `@modelcontextprotocol/sdk`(未安装 → `unsupported-capability`,details 带 `capability:'mcp'` 与 `install`)。
  - 宿主在装配前 `await source.connect()`:stdio 握手并分页 `tools/list`,连接与已列工具存在 source 上;
  - 已有连接时(含已关闭)幂等返回同一连接。
  - 失败为 `invalid-channel`(details 恰好 `{toolSource: 声明的 namePrefix, reason}`)且不留半连接。
  - 已连接但列出的工具没有名字时,转换同样只以该 `namePrefix` 与 `reason:'mcp-tool-without-name'` 拒绝,不回显启动命令、`serverId`、参数、env 或异常文本。
  - 转换规则与执行面见 [core/tool](../core/tool/README.md) 与 [server](../server/README.md)。
- **tool**:
  - `defineTool({name, description, parameters, parse?, execute, toModel?, sources?, replay?})`——宿主工具声明:`name` 按工具名形状校验且保留名(`end`/`read_artifact` 与 F7 起的 `conversation_create`/`conversation_observe`/`conversation_cancel`/`conversation_message`)拒绝(`reserved-tool-name`);
  - `parameters` 必须是普通对象且 `type` 为 `"object"`,否则 `invalid-tool`(执行时按 [core/tool/schema](../core/tool/README.md) 的受支持子集校验);
  - `parse` 为可选同步参数转换;
  - `execute(args, ToolContext)` 为宿主回调,`ToolContext` 必选 `{callRef, name, requestId, turnId, configurationKey, generation, parentConversationId}`:前四项为调用身份,`configurationKey` 与 `parentConversationId` 为 `string | null`(根或无配置为 null),`generation` 为 number(根为 0),后三项不替代当前授权(停止信号与期限由执行层闭包持有,不建通用扩展点);
  - `toModel` 为可选模型投影回调(收证据副本,须返回文本);
  - `sources` 默认 `[]`,随派发授权透传;
  - `replay` 取 `safe`/`unsafe`(默认 `unsafe`,F5 仅持久声明)。
- **workflow**:
  - `defineWorkflowChannel({name, version, execute:{configurations}, initial, advance, progress?, readOutput?, delegation?, limits?, configuration?})`——程序控制的单次流程声明。
  - `execute.configurations` 是至少一项的命名配置表,每项 `{model, instructions, sampling?, tools?, end?}`:`model`/`sampling` 按 channel 规则冻结请求,`tools` 是三态用户工具声明(省略或 null 继承可继承面——workflow/loop 无 channel 级上限,即全部注册用户工具;显式 `[]` 无用户工具;
  - 显式名单按声明序与该面求交),装配解析未注册名 → `invalid-channel`,刷新只丢弃已不在注册面的名字(见 [core/tool](../core/tool/README.md)),`end` 是调查完成候选的 object 根 JSON Schema(`invalid-channel`);
  - `initial(content)` 解析接纳正文为流程 state,`advance(progress, ctx)` 每次推进一个阶段(`WorkflowProgress` 携带 `state`/`saved`/`investigations`/`requests`/`revision`),`readOutput(output, state)` 可选校验最终输出(`invalid-read-output` 拒绝非函数);
  - `delegation` 与 interactive 同形同校验(`parseDelegation`,`invalid-delegation`),声明后该 channel 的调查以第 0 代身份获得四个协调工具并成为委派父级(见 [core/conversation/delegation](../core/conversation/delegation/README.md))。
  - workflow channel 的 `limits` 接受 `timeoutMs`(本输入接纳起算的绝对期限;省略则记录不写 `deadlineAt`)、调查预算 `maxModelCalls`/`maxToolCalls` 与每工具批并发上限 `maxConcurrentTools`。期限与预算均为正安全整数,0 与越界为 `invalid-limits`;并发上限省略时消费者默认 1。
- **loop**:
  - `defineLoopChannel({name, version, intervalMs, execute, initial, advance, progress?, readOutput?, delegation?, limits?, configuration?})`——固定间隔 loop 声明。
  - `intervalMs` 为固定时间点间隔(正安全整数,否则 `invalid-channel`);
  - `execute` 与 workflow **同形同校验**(共享 `readExecute`:至少一项命名配置、逐配置解析 provider/model/工具、`end` schema);
  - `initial(content)` 由服务**每轮**调用一次把固定输入解析为该轮 state(因此轮间不继承任何解析产物);
  - `advance`/`readOutput` 与 workflow 相同;
  - `limits` 只接受 `timeoutMs`(本轮接纳起算的期限)、`maxModelCalls`/`maxToolCalls`(单轮调查的模型轮与工具调用上限)及`maxConcurrentTools`(每个工具批的并发上限),其他键(如交互队列容量)一律 `invalid-limits`;
  - `delegation` 与 workflow 同形同校验。
  - 声明随 session 冻结,每轮执行都按同一冻结配置进行。
- **progress 声明**：
  - workflow／loop 的 input 与冻结 channel 均可声明 `progress?: WorkflowProgressProjection`，类型为 `(checkpoint: WorkflowProgress) => unknown`，复用 advance 的检查点形状。
  - 省略或 `undefined` 时不保留属性；
  - 其余非函数值（含 `null`）为 `invalid-progress`／400。
  - 工厂只保留原函数引用，不调用或探测返回值，async function 也可装配；
  - 执行期由 [session/progress.ts](../session/progress.ts) 在 workflow 首次及 loop 每轮完整 initial checkpoint 后同步求值，结果与原 input／checkpoint／schedule 同批保存，Promise／thenable 与非法 JSON 为 invalid-progress。
  - 显式 `ctx.save` 也在原资格内对含新 saved 的 prospective checkpoint 同步求值，复核原资格与 basis 后随原 checkpoint 批保存；
  - request/cache/candidate/finish/continue/cold/read 不重算。
  - 该类型从 `workflowChannel.ts` 导出供 loop 复用，暂未从包根导出，可通过回调参数内联推断。
- **共享选项**:`CHANNEL_NAME` 名形状、`readSampling`(`sampling.maxOutputTokens` 正整数)、`readLimits`(`limits.timeoutMs`/`maxToolCalls`/`maxModelCalls`/`maxQueuedInputs`/`maxConcurrentTools` 正安全整数,按 kind 的 allowed-key 集合拒绝非法键或值为 `invalid-limits`)。
- **provider**:
  - `validateProvider(value)` 校验并克隆 provider 声明(id/baseUrl 仅 http(s) 且无凭证或查询串/auth scheme+credentialRef/models 的 id 唯一、`wireModelId`、正整数限额/outputLimitField),`splitModel(model)` 拆分目录身份。
  - `baseUrl` 的取值集合由根 [model-catalog](../../../openspec/specs/model-catalog/spec.md)「baseUrl 的可观察取值集合」规定,`httpUrl` 逐条落地,统一以 `invalid-provider-url`(400)在装配期拒绝:**原始串**判定(先于解析结果)——非字符串;
  - U+0000–U+0020 控制字符与空格;
  - 反斜杠、U+007F、U+0080–U+009F、非断空格 U+00A0;
  - 非法百分号转义(`%(?![0-9a-fA-F]{2})`);
  - `?`/`#` 出现在任何位置即视为 query 或 fragment(含空形态,如 `https://h/v1?`、`https://h/v1#`);
  - 缺 authority(scheme 后必须有非空 `//authority`,覆盖 `http:/example`、`http:h/v1`、`http:///example`);
  - authority 内含任何 `@` 即 userinfo(含空 user,如 `http://@h/`)。
  - 解析失败、scheme 非 http/https、越界或非数字端口、不可解析的 IPv6 字面量由解析器判定。
  - 以原始串判定是必须的:WHATWG 会把空 query/fragment 解析掉(声明的路径前缀随之丢失)、把空 userinfo 解析成"没有 userinfo"、把首个路径段提升为 host、把 `\` 读作路径分隔符、把 DEL/C1/NBSP 百分号编码,修复后的结果已看不出缺陷。
  - 合法 `baseUrl` 原样保留用于地址组合,不做规范化改写;
  - 协议层因此不可能拿到一个解析不出 `chat/completions` 的地址(见 [llm/protocol.ts](../llm/protocol.ts))。
  - 模型条目可选 `streamByteLimit`:正整数且不超过 64 MiB,缺省则不写该字段;
  - 它只覆盖该模型的传输流字节上限,不改变语义上限(见 [llm](../llm/README.md))。
  - 超出范围、非整数或布尔值与其他模型字段一样报 `invalid-model`。

- **公开配置面(D1/D2)**:
  - 四个 `define_*_channel` 都接受可选 `configuration`。
  - `undefined`/`null` 表示不开放,创建 session 时 session 记录不写 `configuration`。
  - 声明形状见 [session-configuration](../../../openspec/specs/session-configuration/spec.md);
  - 未知字段、未声明选择器、未知 limit 名、以及放不下宿主默认值的范围在声明期拒绝 `invalid-configuration`(400)。
  - 通过后 channel 只保留公开快照 `{options, values}`:指令预设仅 `{label}`,knowledge 仅 ID 数组,各开放字段的 value 是该 channel 的宿主默认(位置=generation `generate`、interactive `main`、workflow/loop 各 `execute.configurations` 名,以及 `delegate:<target>`)。
  - 公开配置面在声明期看不到注册面:省略 `tools` 的位置把 `tools` 选择器留到装配投影(声明期既不投影也不报错),显式 `[]` 与显式名单的位置在声明期按自身声明校验并可打开。
  - 声明通过后 channel 另保留一份声明副本 `configurationDeclaration`(深拷贝,interactive/workflow/loop 适用);
  - [server](../server/README.md) 在绑定解析后以 `freezeSurface(channel, declaration, effective)` 对采纳副本重建公开面:选择器 = 声明名单 ∩ 该位置的有效用户工具面,默认 = 该有效面(省略位置得到继承面、显式 `[]` 得到空面、显式名单得到名单∩面),PUT 面外名字为 `invalid-configuration`;
  - 宿主原声明、默认值与 `availableHash`(只哈希声明名)不变。
  - 私有指令正文和 knowledge 目录不留在快照里:预设正文另存为 channel.`instructionPresets`(按选择器与预设 id);
  - knowledge 只留宿主目录 `knowledgeDirectory` 与 `knowledgeIds`(`null` 表示声明省略了 `ids`,由 session 初始化发现)。
  - 二者都不进快照、不写日志,装配时随 channel 一起独立复制。
  - 声明期不读目录。
  - 快照随 channel 冻结并在 `createSession` 的初始批写入 session 记录,此后读取不再看当前 channel(装配后的重建只影响其后新建的 session)。
  - `acceptExplicit`/`projectValues` 按同一快照校验并补全 PUT 的稀疏显式层。

未实现:Conversation 声明、credential resolver 声明、其余 limits 项。skills 目录扫描在 session 初始化,见 [session/skills.ts](../session/skills.ts)。

## 文件

- `channel.ts`:`Channel` 联合类型(`GenerationChannel | InteractiveChannel | WorkflowChannel | LoopChannel`)。
- `configOptions.ts`:`Sampling`/`Limits` 类型、`CHANNEL_NAME` 与 `readSampling`/`readLimits` 共享声明校验(按 kind 的 allowed keys 解析并复制 limits 标量,包括仅 interactive 的 `maxQueuedInputs` 与 interactive/workflow/loop 的 `maxConcurrentTools`)。
- `configuration.ts`:
  - `ConfigurationSurface`/`ConfigurationOptions`/`ConfigurationValues`/`ConfigurationView`/`ConfigurationDeclaration`/`InstructionPresetTable` 类型与公开配置面读取:选择器位置解析(省略 `tools` 的位置解析为延迟面)、`freezeSurface`(声明→`{options, values}` 快照;
  - 可选 `effective` 映射按装配后的有效用户工具面重建 `tools` 选项与默认)、
  - `captureDeclaration`(深拷贝宿主声明供装配重建)、
  - `captureInstructionPresets`(把私有预设正文留在 channel 上,不进快照)、
  - `acceptExplicit`(PUT 显式层形状、范围与模型输出/上下文适配)、
  - `projectValues`(把显式层补到宿主默认上)、
  - `captureKnowledge`/
  - `keepKnowledge`(只留目录和 `ids` 是否省略,不扫描),
  - 以及 journal 记录 id `EXPLICIT_KEY`/
  - `branchExplicitId`。
  - 不读 skills 目录,不做授权。
- `generationChannel.ts`:`GenerationChannel`/`GenerationChannelInput`/`ReadOutput` 声明与 `defineGenerationChannel` 工厂(再导出 `Sampling`/`Limits`)。generation 没有工具选择器,因此不保留声明副本、不参与装配重建。
- `interactiveChannel.ts`:`InteractiveChannel`/`InteractiveChannelInput` 声明与 `defineInteractiveChannel` 工厂(含 `limits.maxQueuedInputs`/`maxConcurrentTools`、`tools` 上限、内嵌 `delegation` 的读取,以及供装配重建的 `configurationDeclaration`)。
- `loopChannel.ts`:`LoopChannel`/`LoopChannelInput` 声明与 `defineLoopChannel` 工厂(`intervalMs` 正安全整数、复用 workflow 的 `readExecute`、limits 仅 `timeoutMs`/`maxModelCalls`/`maxToolCalls`/`maxConcurrentTools`、`readOutput`、内嵌 `delegation` 的读取与 `configurationDeclaration`)。
- `delegation.ts`:`Delegation`/`DelegationInput`/`DelegationBinding` 类型与 `parseDelegation` 校验(边界整数、target 名形状、target 配置与必需的 `end` schema)。
- `workflowChannel.ts`:
  - `WorkflowChannel`/
  - `WorkflowConfiguration`/
  - `WorkflowBinding`/
  - `WorkflowProgress`(loop 轮另带可选 `round`/`schedule`)/`WorkflowProgressProjection`/
  - `WorkflowAdvance`/
  - `WorkflowInitial`/
  - `WorkflowReadOutput` 类型与 `defineWorkflowChannel` 工厂(命名配置校验、`end` schema 与三态 `tools` 声明读取、内嵌 `delegation` 的读取、`configurationDeclaration`,并导出 loop 复用的 `readExecute`/`readConversationConfiguration`,channel limits 含 `timeoutMs`、调查预算与 `maxConcurrentTools`)。
- `provider.ts`:`Provider`/`ProviderModel` 类型、`validateProvider` 声明校验(含 `httpUrl` 的 baseUrl 取值集,原始串判定面见 `HIDDEN_BY_PARSING`/`BAD_PERCENT_ESCAPE`/`RAW_AUTHORITY`)、`splitModel` 目录身份拆分。
- `tool.ts`:`ToolDefinition`/`ToolInput`/`ToolContext` 类型、`TOOL_NAME`/`RESERVED_TOOL_NAMES` 与 `defineTool` 工厂。
- `mcpTool.ts`:
  - `McpToolSource` 与 `defineMcpTools`(惰性声明、`connect`/`store`)、`convertFace`(0.1.0 schema 子集、根 `inputSchema` 缺 `type:"object"` 时 `invalid-channel`、无名字工具的公开 details 只有声明的 `namePrefix` 与 `mcp-tool-without-name`、`mcp:<command>:<tool>` sources、`replay:'unsafe'`、text 结果经 `toModel` 原文投影)。
  - SDK 不在本文件导入。

上一级:[TypeScript README](../../README.md)
