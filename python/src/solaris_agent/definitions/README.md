# definitions:公开定义

## 用途:

描述使用方能装配什么:channel 工厂(generation/workflow/interactive/loop)、配置选项、Tool 与 Conversation 配置、provider/model 声明。

## 架构位置与职责边界:

- 以原生数据类型和 callable 表达的纯声明层,由包根显式导出,不依赖具体执行器(执行在 core);构造声明可执行必要的本地校验,文件 I/O、模型请求和 session 状态归实际所有者。
  - 校验通过后,`limits`、`sampling`、configuration(含 `end`)、delegation target 与工具 `parameters` 等嵌套 JSON 会深拷贝进已采用的声明;装配时还会结构复制每个 channel 与工具定义对象(回调仍保留宿主引用),宿主再改原 dict/list 或原声明对象都不会替换已采用的值。
  - 职责详情见 [arch_example/definitions](../../../../arch_example/definitions/README.md)。

## 当前功能(F1-F8):

- `define_generation_channel(name, version, model, instructions, sampling?, limits?, read_output?)`:无工具单次 channel(sampling.maxOutputTokens / limits.timeoutMs 正整数校验,read_output callable);
  - sampling 错误报 invalid-sampling,limits 错误报 invalid-limits。
  - generation 结构上不可能声明工具。
- `define_interactive_channel(name, version, model, instructions, sampling?, limits?, tools?, delegation?)`:主 conversation 声明——instructions 冻结为 conversation 前缀消息;
  - `limits.timeoutMs` 为每输入接纳起算的期限,`limits.maxQueuedInputs` 为 followUp FIFO 队列容量上限(未声明即不限),`limits.maxToolCalls` 为每 turn 工具调用上限;
  - `limits.maxConcurrentTools` 可声明正安全整数作为每个 conversation 普通工具批的并发上限(缺省保留 absent,消费者按 1 读取);
  - `read_output(output, content)` 可选,用于校验 `end` 候选(无声明时 `end` 至少须为 JSON 对象);
  - `tools` 为该 channel 的用户工具名上限(合法唯一标识符列表,装配时对 server 注册解析,见 [core/tool](../core/tool/README.md));
  - `delegation` 声明受监督子对话目标(F7,见下)。
- `define_workflow_channel(name, version, execute, initial, advance, read_output=None, delegation=None, limits=None, progress=None)`:F6 workflow 声明——`execute={"configurations": {name: {model, instructions, sampling?, tools?, end?}}}`(至少一个配置;model 必须可解析、instructions 字符串、sampling 同 generation、tools 三态(省略或 null 继承可继承面,显式 [] 禁用用户工具,显式名单与该面求交;未注册名装配期 invalid-channel)、`end` 为 `{type:"object"}` JSON Schema 调查完成候选定义);
  - `initial(content?)` 把接纳输入解析为工作流 state(可选参元,同步,非 JSON 返回在接纳时按 invalid-input 拒绝);
  - `advance(checkpoint, ctx)` 每阶段一次驱动(同步或协程,收最新检查点克隆与 `WorkflowContext`);
  - `read_output(output, state)` 可选终验(非 ServiceError 异常 → failed/invalid-output)。
  - `limits` 可声明 `maxModelCalls`/`maxToolCalls` 限定**单个调查**的模型轮与工具调用数(未声明即不限;超出使输入 failed/`model-limit`|`tool-limit`,遗漏 end 的纠正与被禁 end 的循环因此有界),
  - `timeoutMs`(该输入自己的接纳起算期限,正安全整数,`0` 拒绝;缺省不写 `deadlineAt`),
  - 以及 `maxConcurrentTools`(正安全整数,会话级固定,缺省 absent)。
  - 配置面只有 channel 声明了的限额才能开放,`timeoutMs` 的 ceiling 就是该声明值;未声明时配置该键为 `invalid-configuration`。
  - 声明形状错误报 invalid-channel / invalid-model / invalid-instructions / invalid-sampling / invalid-read-output / invalid-limits。
  - 每个配置在装配时独立解析 provider/model 目录与工具名单(见 [server](../server/README.md));带 `end` 的配置才能用于调查(运行时缺 end → missing-end-schema);`delegation` 同 interactive(F7)。
- `delegation` 声明(`delegation.py`):`{"maxGeneration": ≥0, "maxChildren": ≥1, "targets": {name: 配置}}`——target 即一个普通 conversation 配置(`configuration.py` 共享冻结:同 workflow 配置形状)且**必须**声明 `end` schema(child 完成只能来自有效 end 候选);
  - targets 可为空映射(不存在合法创建目标);
  - 形状/边界错误 → invalid-delegation。
  - 装配时逐 target 解析绑定(见 [server](../server/README.md)),语义见 [core/conversation/delegation](../core/conversation/delegation/README.md)。
- `define_loop_channel(name, version, interval_ms, execute, initial, advance, read_output=None, delegation=None, limits=None, progress=None)`:F8 loop 声明——`interval_ms` 为固定间隔(正安全整数,否则 invalid-channel);
  - `execute` 与 workflow 同形(至少一个配置,逐配置独立解析 provider/model/工具);
  - `initial(content?)` 每轮把固定输入解析为该轮 state(服务每轮调用一次,故轮间不继承任何解析产物);
  - `advance(checkpoint, ctx)` 与 `read_output(output, state)` 同 workflow;
  - `limits` 可声明 `timeoutMs`(本轮接纳起算期限)、`maxModelCalls`/`maxToolCalls`(单轮调查预算)与 `maxConcurrentTools`(正安全整数,会话级固定,缺省 absent),其他键(如交互队列容量)一律 invalid-limits;
  - `delegation` 同 workflow(F7)。
- `define_tool(name, description, parameters, execute, parse?, to_model?, sources?, replay?)`:宿主工具声明——保留名 `end`/
  - `read_artifact` 与四个 `conversation_*` 系统工具名拒绝 reserved-tool-name(伪装系统工具在装配前失败);
  - `parameters` 须为 `{type:"object"}` JSON Schema(校验子集见 [core/tool/arguments](../core/tool/README.md));
  - `parse` 参数转换、`to_model` 模型投影回调、`sources` 材料来源列表(默认空)、`replay` 为 `"safe"|"unsafe"`(默认 unsafe):它决定普通工具在进入宿主 execute 之前是否先登记 running——`unsafe` 在 `execute` 之前落 running(崩溃留下"已发出、结果未知"),
  - `safe` 在进入之前不登记(崩溃或停止于此前保持未执行且无材料);
  - 一旦进入 execute,两档都留下已派发、结果未知、材料保留的事实,两档都不触发恢复时的自动重派,也不用于推断并行资格或放宽额度;
  - 声明形状错误报 invalid-tool。
  - callbacks 不持久化。
- `define_mcp_tools(command, env?, name_prefix="mcp_")`(close-contract-gaps A,`mcp_tool.py`):MCP 工具源声明——冻结为 `McpToolSource` dataclass(`command` 启动命令列表、`env` 额外环境变量、`name_prefix` 名称前缀),
  - **惰性:不启动进程、不连接**;
  - 声明期即要求可选 `mcp` 依赖组(未安装 → `unsupported-capability`/400,`details.install` 给出 `pip install "solaris-agent[mcp]"`);
  - command 须为非空字符串列表、env 须为字符串到字符串的映射、name_prefix 须为字符串,形状错误沿本地 `invalid-tool` 拒绝。
  - 连接不在声明期:宿主装配前 `await source.connect()` 完成握手与分页 list_tools,并把连接与已列工具存在 source 上(已存连接时重复 connect 幂等返回;失败沿 `invalid-channel` 且不留半连接,缺依赖同样是 `unsupported-capability`)。
  - 同步 `create_agent_server(mcp_sources=[...])` 只把已列工具转成 `ToolDefinition`(见 [core/tool](../core/tool/README.md) 与 [server](../server/README.md));
  - 未连接的源以 `invalid-channel` 拒绝,details 恰好 `{toolSource: name_prefix, reason: mcp-source-not-connected}`。
  - 已列工具没有名字时 `convert_face` 同样拒绝,details 恰好 `{toolSource: name_prefix, reason: mcp-tool-without-name}`。
  - 两条都不回显启动命令、参数或 env。
  - 刷新经 `AgentServer.refresh_mcp_tools(source)` 用同一声明对象重连,校验通过后才替换 source 上的连接。
- provider 声明校验(validate_provider)与 "provider/model" 目录身份拆分(split_model)。
  - `baseUrl` 的取值集合由根 [model-catalog](../../../../openspec/specs/model-catalog/spec.md)「baseUrl 的可观察取值集合」规定,`_http_url` 逐条落地:接受须为 `http`/`https`、可解析、有 authority 且端口在 0-65535;
  - 拒绝非字符串、其他协议、缺 authority(如 `http:/example`)、越界或非数字端口、userinfo(含空 user,如 `http://@h/`)、query 与 fragment(含空 query/fragment,如 `https://h/v1?`、`https://h/v1#`)、任何 U+0000–U+0020 控制字符或空格。
  - 兜底子句在此同处落地:以**原始串**拒绝 RFC 3986 不允许的字符与转义——反斜杠、U+007F `DEL`、U+0080–U+009F C1 控制符、非断空格 U+00A0,以及不构成 `%XX` 两位十六进制的百分号转义(如 `%zz`、末尾裸 `%`);合法 `%20`/`%41` 等原样放行,不解码也不重写。
  - 这两类取值 `urlsplit` 不修复、`urljoin` 原样带入 `yarl`:反斜杠 authority 与 authority 中的 C1 控制符直接抛 `InvalidUrlClientError`,其余带着非法字符进 DNS;
  - 两条路径都被 [llm](../llm/README.md) 兜成可重试 `transport`,把声明缺陷报成网络故障。
  - 统一以 `invalid-provider-url`(400)在装配期拒绝;合法地址原样保留供 [llm](../llm/README.md) 以 `urljoin` 组合,不做规范化改写。
  - 模型条目可选 `streamByteLimit`:正整数且不超过 64 MiB,缺省则不写该字段;它只覆盖该模型的传输流字节上限,不改变语义上限(见 [llm](../llm/README.md))。
  - 超出范围、非整数或布尔值与其他模型字段一样报 `invalid-model`。

- workflow／loop 的公开可选 keyword `progress=None` 声明同步 `progress(checkpoint)` 业务投影回调，channel 的 `progress` 属性保留原 callable 引用；省略或 `None` 表示未声明，其他非 callable 值报 `invalid-progress`/400。
  - 声明层只检查 callable，不执行 callback、不探测 checkpoint 或业务返回值，因此异步 callable 也在此保留，awaitable 返回由后续 runtime 在调用边界拒绝。
  - 该回调在原 initial／显式 save 边界生成 JSON 业务投影并与 checkpoint 同批提交，详见 [F11 业务进度设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-inputs.md)。
  - 当前 workflow 首次接纳及 loop 每轮 initial，以及显式 `ctx.save(value)` 均已接线：同步求值、复制 JSON 并随对应 checkpoint 原批保存，awaitable、非 JSON 或普通异常为 invalid-progress；advance 的副本不含私有 progress。
  - save 使用包含本次 saved 的 prospective checkpoint 求值，回调及结果复制后复核原资格与所依据 checkpoint 镜像身份；重入修改 checkpoint 时外层 invalid-workflow-call，不能覆盖内层结果，也不重跑投影追赶。
  - 未声明时保持原 save 从最新 checkpoint 合并的行为。
  - request 缓存、调查候选、finish、读取、冷开、continuation 与恢复准备不重算投影；finish 保留最近已提交 details，显式恢复后的新合法 save 才重新求值。
  - 跨语言业务进度独立审查与里程碑验收仍由根 F11 change 组织。

- 公开配置面(D1):四个 `define_*_channel` 都接受可选 `configuration`。
  - `None` 表示不开放,创建 session 时 session 记录不写 `configuration`。
  - 声明形状见 [session-configuration](../../../../openspec/specs/session-configuration/spec.md);未知字段、未声明选择器、以及放不下宿主默认值的范围在声明期拒绝 `invalid-configuration`(400)。
  - 通过后公开快照 `{options, values}` 只留预设 `{label}` 和 knowledge ID,各开放字段的 value 是该 channel 的宿主默认。
  - `tools` 选择器在声明期只能按该 conversation 自己的声明名单校验:省略 `tools` 的位置此时不产出 `tools` 选项,因为它的继承面要等装配求交;
  - 这类位置由 [server](../server/README.md) 在绑定解析后按有效工具面重建快照,选项不超出该面、宿主默认就是该面;
  - 注册面经 `refresh_mcp_tools` 变化时按刷新后的面再重建一次,只影响其后新建的 session(已建 session 保持创建记录里的快照)。
  - 声明原文另存为 channel.`configuration_declaration`(深拷贝),供这次重建使用。
  - 私有预设正文另外留在 channel.`instruction_presets`,不进入快照,也不写入 session 记录。
  - knowledge 目录留在 channel.`knowledge_directory`(省略 `ids` 时 `knowledge_ids` 为 `None`),声明期不读盘。
  - 公开快照在 `create_session` 写入 session 记录;此后读取不再看当前 channel。
  - 新 session 才扫描目录,正文进该 session 的私有快照(见 [session](../session/README.md))。

`Session.configure` 已能完整替换稀疏显式层(见 [session](../session/README.md))。输入接纳时把当时的默认层加显式层复制进该输入的 `selection`(见 session 的 D3)。预设正文和 skill 正文都不写入公开日志。

## 文件

- `__init__.py`:包入口,再导出 channel 工厂、tool 工厂(本地与 MCP 源)与 provider 校验。
- `generation_channel.py`:`GenerationChannel` 声明值与工厂;含多个 channel 共用的声明校验(name 正则、sampling、正整数,按字段区分错误码)。
- `configuration.py`:共享的命名 conversation 配置冻结(`WorkflowConfiguration` 声明值 + `freeze_configuration`:model/instructions/sampling/tools/end 校验),
  - 供 workflow 配置、loop 配置与 delegation target 复用。
  - `tools` 保留三态:`None`(省略或 null,继承可继承面)、`[]`(显式禁用用户工具)、非空名单(显式选择,调用方列表会被复制)。
  - 公开配置面在声明期看不到注册面,因此省略 `tools` 的位置要先留空、装配后再按有效面补齐。
  - 装配解析见 [server](../server/README.md)。
  - 同文件的 `freeze_surface(channel, declaration, effective=None)` 校验并冻结公开配置面快照(选择器、范围、预设 label、宿主默认值);
  - `effective`(selector → 有效用户工具名)由装配在绑定解析后传入,此时 `tools` 选项限定在该面内、默认值即该面,不给 `effective` 时保持声明期口径;
  - 不读 skills 目录。
  - `capture_declaration` 深拷贝声明原文供装配重建公开面。
  - `accept_explicit` 按同一快照校验 PUT 的稀疏显式层(未知字段、null、重复项、范围、未声明选择器、模型输出与目录上限及固定 headroom),`project_values` 把该层补到宿主默认上。
  - `resolve_selection` 是这份补齐结果的接纳副本。
  - `capture_instruction_presets` 把预设正文留在 channel 上,不进公开快照。
  - `capture_knowledge` 只留下目录字符串,以及 `ids` 省略与否;不扫描。
- `delegation.py`:delegation 声明冻结(边界、target 名与配置形状,end 必填)。
- `interactive_channel.py`:`InteractiveChannel` 声明值与 `define_interactive_channel` 工厂(含 limits:timeoutMs/maxQueuedInputs/maxToolCalls/maxConcurrentTools、tools 名单、`read_output` 终验回调与 delegation 校验)。
- `loop_channel.py`:`LoopChannel` 声明值与 `define_loop_channel` 工厂(interval_ms 正整数、execute 复用 workflow 冻结、limits 仅 timeoutMs/maxModelCalls/maxToolCalls/maxConcurrentTools 且为正安全整数)。
- `workflow_channel.py`:`WorkflowChannel` 声明值与 `define_workflow_channel` 工厂(execute.configurations 逐项经共享冻结;`limits` 冻结 timeoutMs/maxModelCalls/maxToolCalls/maxConcurrentTools 为正安全整数,`timeoutMs` 缺省不设期限)。
- `provider.py`:`validate_provider` 校验并克隆 provider 声明(含 `_http_url` 的 baseUrl 取值集校验);`split_model` 拆分目录身份。
- `tool.py`:`ToolDefinition` 声明值与 `define_tool` 工厂(保留名、schema/callbacks/sources/replay 校验)。
- `mcp_tool.py`:`McpToolSource` 声明值、
  - `define_mcp_tools` 工厂与 `connect`(惰性声明、可选依赖门、装配前握手与列表、0.1.0 JSON schema 子集校验 `_check_subset`、`convert_face` 转换(无名字工具的公开 details 只用 `name_prefix` 与 `mcp-tool-without-name`)、`_execute` 会话调用包装);
  - `mcp` 包 import 不在本层,连接运行时见 [core/tool](../core/tool/README.md)。

## 共同合同:

- [根 openspec](../../../../openspec/) ·
  - [multilanguage-sdk](../../../../openspec/specs/multilanguage-sdk/spec.md) ·
  - [model-catalog](../../../../openspec/specs/model-catalog/spec.md) ·
  - [generation-channel](../../../../openspec/specs/generation-channel/spec.md) ·
  - [interactive-channel](../../../../openspec/specs/interactive-channel/spec.md) ·
  - [workflow-channel](../../../../openspec/specs/workflow-channel/spec.md) ·
  - [loop-channel](../../../../openspec/specs/loop-channel/spec.md)
