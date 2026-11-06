# definitions:公开定义

**用途**:描述使用方能装配什么:channel 工厂(generation/workflow/interactive/loop)、配置选项、Tool 与 Conversation 配置、provider/model 声明。

**架构位置与职责边界**:以原生数据类型和 callable 表达的纯声明层,由包根显式导出,不依赖具体执行器(执行在 core);构造声明可执行必要的本地校验,文件 I/O、模型请求和 session 状态归实际所有者。职责详情见 [arch_example/definitions](../../../../arch_example/definitions/README.md)。

**当前功能**(F1-F8):

- `define_generation_channel(name, version, model, instructions, sampling?, limits?, read_output?)`:无工具单次 channel(sampling.maxOutputTokens / limits.timeoutMs 正整数校验,read_output callable);sampling 错误报 invalid-sampling,limits 错误报 invalid-limits。generation 结构上不可能声明工具。
- `define_interactive_channel(name, version, model, instructions, sampling?, limits?, tools?, delegation?)`:主 conversation 声明——instructions 冻结为 conversation 前缀消息;`limits.timeoutMs` 为每输入接纳起算的期限,`limits.maxQueuedInputs` 为 followUp FIFO 队列容量上限(未声明即不限),`limits.maxToolCalls` 为每 turn 工具调用上限;`limits.maxConcurrentTools` 可声明正安全整数作为每个 conversation 普通工具批的并发上限(缺省保留 absent,消费者按 1 读取);`read_output(output, content)` 可选,用于校验 `end` 候选(无声明时 `end` 至少须为 JSON 对象);`tools` 为该 channel 的用户工具名上限(合法唯一标识符列表,装配时对 server 注册解析,见 [core/tool](../core/tool/README.md));`delegation` 声明受监督子对话目标(F7,见下)。
- `define_workflow_channel(name, version, execute, initial, advance, read_output=None, delegation=None)`:F6 workflow 声明——`execute={"configurations": {name: {model, instructions, sampling?, tools?, end?}}}`(至少一个配置;model 必须可解析、instructions 字符串、sampling 同 generation、tools 合法唯一名单、`end` 为 `{type:"object"}` JSON Schema 调查完成候选定义);`initial(content?)` 把接纳输入解析为工作流 state(可选参元,同步,非 JSON 返回在接纳时按 invalid-input 拒绝);`advance(checkpoint, ctx)` 每阶段一次驱动(同步或协程,收最新检查点克隆与 `WorkflowContext`);`read_output(output, state)` 可选终验(非 ServiceError 异常 → failed/invalid-output)。`limits` 可声明 `maxModelCalls`/`maxToolCalls` 限定**单个调查**的模型轮与工具调用数(未声明即不限;超出使输入 failed/`model-limit`|`tool-limit`,遗漏 end 的纠正与被禁 end 的循环因此有界),以及 `maxConcurrentTools`(正安全整数,会话级固定,缺省 absent)。声明形状错误报 invalid-channel / invalid-model / invalid-instructions / invalid-sampling / invalid-read-output / invalid-limits。每个配置在装配时独立解析 provider/model 目录与工具名单(见 [server](../server/README.md));带 `end` 的配置才能用于调查(运行时缺 end → missing-end-schema);`delegation` 同 interactive(F7)。
- `delegation` 声明(`delegation.py`):`{"maxGeneration": ≥0, "maxChildren": ≥1, "targets": {name: 配置}}`——target 即一个普通 conversation 配置(`configuration.py` 共享冻结:同 workflow 配置形状)且**必须**声明 `end` schema(child 完成只能来自有效 end 候选);targets 可为空映射(不存在合法创建目标);形状/边界错误 → invalid-delegation。装配时逐 target 解析绑定(见 [server](../server/README.md)),语义见 [core/conversation/delegation](../core/conversation/delegation/README.md)。
- `define_loop_channel(name, version, interval_ms, execute, initial, advance, read_output=None, delegation=None, limits=None)`:F8 loop 声明——`interval_ms` 为固定间隔(正安全整数,否则 invalid-channel);`execute` 与 workflow 同形(至少一个配置,逐配置独立解析 provider/model/工具);`initial(content?)` 每轮把固定输入解析为该轮 state(服务每轮调用一次,故轮间不继承任何解析产物);`advance(checkpoint, ctx)` 与 `read_output(output, state)` 同 workflow;`limits` 可声明 `timeoutMs`(本轮接纳起算期限)、`maxModelCalls`/`maxToolCalls`(单轮调查预算)与 `maxConcurrentTools`(正安全整数,会话级固定,缺省 absent),其他键(如交互队列容量)一律 invalid-limits;`delegation` 同 workflow(F7)。
- `define_tool(name, description, parameters, execute, parse?, to_model?, sources?, replay?)`:宿主工具声明——保留名 `end`/`read_artifact` 与四个 `conversation_*` 系统工具名拒绝 reserved-tool-name(伪装系统工具在装配前失败);`parameters` 须为 `{type:"object"}` JSON Schema(校验子集见 [core/tool/arguments](../core/tool/README.md));`parse` 参数转换、`to_model` 模型投影回调、`sources` 材料来源列表(默认空)、`replay` 为 `"safe"|"unsafe"`(默认 unsafe,声明性字段);声明形状错误报 invalid-tool。callbacks 不持久化。
- provider 声明校验(validate_provider)与 "provider/model" 目录身份拆分(split_model)。`baseUrl` 的取值集合由根 [model-catalog](../../../../openspec/specs/model-catalog/spec.md)「baseUrl 的可观察取值集合」规定,`_http_url` 逐条落地:接受须为 `http`/`https`、可解析、有 authority 且端口在 0-65535;拒绝非字符串、其他协议、缺 authority(如 `http:/example`)、越界或非数字端口、userinfo(含空 user,如 `http://@h/`)、query 与 fragment(含空 query/fragment,如 `https://h/v1?`、`https://h/v1#`)、任何 U+0000–U+0020 控制字符或空格。兜底子句在此同处落地:以**原始串**拒绝 RFC 3986 不允许的字符与转义——反斜杠、U+007F `DEL`、U+0080–U+009F C1 控制符、非断空格 U+00A0,以及不构成 `%XX` 两位十六进制的百分号转义(如 `%zz`、末尾裸 `%`);合法 `%20`/`%41` 等原样放行,不解码也不重写。这两类取值 `urlsplit` 不修复、`urljoin` 原样带入 `yarl`:反斜杠 authority 与 authority 中的 C1 控制符直接抛 `InvalidUrlClientError`,其余带着非法字符进 DNS;两条路径都被 [llm](../llm/README.md) 兜成可重试 `transport`,把声明缺陷报成网络故障。统一以 `invalid-provider-url`(400)在装配期拒绝;合法地址原样保留供 [llm](../llm/README.md) 以 `urljoin` 组合,不做规范化改写。

未实现:配置选项(configurations)、MCP 工具、replay 的恢复侧执行差异。

**文件**

- `__init__.py`:包入口,再导出 channel 工厂、tool 工厂与 provider 校验。
- `generation_channel.py`:`GenerationChannel` 声明值与工厂;含多个 channel 共用的声明校验(name 正则、sampling、正整数,按字段区分错误码)。
- `configuration.py`:共享的命名 conversation 配置冻结(`WorkflowConfiguration` 声明值 + `freeze_configuration`:model/instructions/sampling/tools/end 校验),供 workflow 配置、loop 配置与 delegation target 复用。
- `delegation.py`:delegation 声明冻结(边界、target 名与配置形状,end 必填)。
- `interactive_channel.py`:`InteractiveChannel` 声明值与 `define_interactive_channel` 工厂(含 limits:timeoutMs/maxQueuedInputs/maxToolCalls/maxConcurrentTools、tools 名单、`read_output` 终验回调与 delegation 校验)。
- `loop_channel.py`:`LoopChannel` 声明值与 `define_loop_channel` 工厂(interval_ms 正整数、execute 复用 workflow 冻结、limits 仅 timeoutMs/maxModelCalls/maxToolCalls/maxConcurrentTools 且为正安全整数)。
- `workflow_channel.py`:`WorkflowChannel` 声明值与 `define_workflow_channel` 工厂(execute.configurations 逐项经共享冻结;`limits` 冻结 maxModelCalls/maxToolCalls/maxConcurrentTools 为正安全整数)。
- `provider.py`:`validate_provider` 校验并克隆 provider 声明(含 `_http_url` 的 baseUrl 取值集校验);`split_model` 拆分目录身份。
- `tool.py`:`ToolDefinition` 声明值与 `define_tool` 工厂(保留名、schema/callbacks/sources/replay 校验)。

**共同合同**:[根 openspec](../../../../openspec/) · [multilanguage-sdk](../../../../openspec/specs/multilanguage-sdk/spec.md) · [model-catalog](../../../../openspec/specs/model-catalog/spec.md) · [generation-channel](../../../../openspec/specs/generation-channel/spec.md) · [interactive-channel](../../../../openspec/specs/interactive-channel/spec.md) · [workflow-channel](../../../../openspec/specs/workflow-channel/spec.md) · [loop-channel](../../../../openspec/specs/loop-channel/spec.md)
