# definitions：公开装配声明

`definitions/` 是使用方能装配什么的声明层：channel/工具工厂与 provider/model 目录身份。这里只做构造期校验与冻结，不依赖执行器。

## 架构位置与职责边界

职责参照 [arch_example/definitions](../../../arch_example/definitions/README.md)。纯声明层：文件 I/O、模型请求、凭证解析和 session 状态归各自所有者；执行在 [core](../core/README.md) 与 [session](../session/README.md)。

本目录的父模块声明在 crate 根相邻的 [../definitions.rs](../definitions.rs)，本目录不含 `mod.rs`。

## 当前功能

F1 的 generation、F4 的 interactive、F6 的 workflow 与 F8 的 loop 四种 channel 与 provider 声明校验，F5 的宿主工具声明，加 F7 的委派声明：

- [`Channel`](channel.rs) 是四类已冻结声明的统一值（`Generation`/`Interactive`/`Workflow`/`Loop`）。
  - `Session`、`ServerOptions`、请求冻结与执行策略都按它取 `name`/
  - `kind`/`model`/`instructions`/
  - `max_output_tokens`/`timeout_ms`/
  - `max_queued_inputs`/`max_tool_calls`/
  - `max_concurrent_tools`/`max_model_calls`/
  - `tool_names`/`read_output`/`workflow`/
  - `loop_channel`/`delegation`，
  - 装配路径用 `define_channel` 按 kind 再校验一次。
  - `From<GenerationChannel>`/`From<InteractiveChannel>`/`From<WorkflowChannel>`/`From<LoopChannel>` 让调用方用 `.into()` 交给 `ServerOptions`。
  - `model()` 返回 `Option`：流程 kind 没有 channel 级模型，采样身份在各命名配置里；`instructions()` 对流程 kind 为空串（每条调查的前缀自带配置指令）。
  - `is_flow()` 归并"检查点驱动的流程 kind"，`flow()` 交回执行链需要的那份声明（workflow 用自己的，loop 由 `LoopChannel::as_workflow` 投影出同形的一个，不带间隔与期限——投影的 `timeout_ms` 固定为 `None`，单轮期限仍只从 `Loop` 变体读取，委派声明跟进去），`timeout_ms()` 对 generation/interactive/workflow 是该输入自己的期限，对 loop 是**单轮**期限。
  - `max_concurrent_tools()` 对 interactive/workflow/loop 返回有效值（缺省为1），generation 为 `None`；loop 的 `flow()` 投影保留其声明。
  - `delegation()` 是三种声明委派的 kind（interactive/workflow/loop）共用的委派声明入口（同形；generation 恒为 `None`）。
- `define_generation_channel(channel)`：无工具单次 channel。
  - name 形状（字母数字起始、允许 `-`/`_`、≤64）、version 非空、model 为 `provider/model`、`max_output_tokens` 为正（`invalid-sampling`）、`timeout_ms` 为正且不超过安全整数（`invalid-limits`）。
  - generation 结构上无法声明工具。
- `define_interactive_channel(channel)`（F4/F5）：主 conversation。
  - 校验同上，并额外接受 `max_queued_inputs`（`followUp` 队列容量）、
  - `max_tool_calls`（一个 turn 的工具调用上限；
  - 声明时必须是正的安全整数，否则 `invalid-limits`）与 `max_concurrent_tools`（一个普通工具批的并发上限；
  - 正安全整数或省略，省略有效值为1，非法值 `invalid-limits`）与 `tools`（本 channel 的用户工具名上限，装配时与 server 级注册求交；
  - 非空、唯一、各自是合法工具名，空列表是无效声明——缺省 `None` 即无工具，否则 `invalid-channel`）。
- `define_mcp_tools(command, env, name_prefix)`：冻结一份 MCP 来源（命令、可选环境、名字前缀，缺省 `mcp_`）。这里不连接。feature `mcp` 关闭时返回 `unsupported-capability`。宿主随后 `connect`（握手并分页列出）；装配只转换已经列出的工具。本地工具仍用 `define_tool`。
- `define_tool(tool)`（F5）：冻结一份宿主工具声明。
  - name 形状同 channel 名（`invalid-tool`）、
  - 保留名 `end`/`read_artifact` 与四个 `conversation_*` 委派系统工具名（F7）拒绝注册（`reserved-tool-name`，伪装系统工具在装配前失败）、
  - description 非空、`parameters` 为 `type:"object"` 的 JSON schema、
  - `sources` 唯一非空、`replay` 为 `Safe`/`Unsafe`（缺省 `Unsafe`）。
  - 回调类型：`Parse`（已校验参数 → 执行快照；回调自己的 `Err` 原样成为该调用的失败，code 与诊断不改写；SDK 的 JSON/schema 判定失败仍是 `invalid-arguments`）、
  - `Execute`（收纯事实 `ToolContext` 的 Value，返回装箱 future，产出证据值或带 code 的失败）、
  - `ToModel`（证据副本 → 模型可见文本，失败即 `invalid-tool-projection`）；回调只留在内存，永不持久化。
- `define_workflow_channel(channel)`（F6/F7b）：程序驱动的流程声明。
  - 校验 name 形状、version 非空、至少一个命名配置、
  - 配置名唯一且合法、每个配置的 `provider/model`、
  - `sampling.maxOutputTokens`（`invalid-sampling`）、
  - `tools`（三态：省略继承可继承面、`[]` 没有用户工具、显式名单唯一且各自合法；未注册名在装配时 `invalid-channel`）、
  - `end`（候选 schema 必须是 `type:"object"`，否则 `invalid-channel`）、`timeout_ms`（一条输入的期限，正的安全整数或省略，否则 `invalid-limits`；缺省不设期限，接纳与显式续行都不写 `deadlineAt`）与调查限额 `max_model_calls`/`max_tool_calls`（正的安全整数，否则 `invalid-limits`；缺省不限）及 `max_concurrent_tools`（一个普通工具批的并发上限，正安全整数或省略、缺省有效值为1，否则 `invalid-limits`）。
  - 可选 `delegation` 字段声明本 channel 的委派目标与递归上限：**复用** `define_delegation` 那一份规则（不在此复制目标形状规则），因此上限错误与 interactive 同码 `invalid-delegation`，未注册的目标工具名在装配时同 interactive 以 `invalid-channel` 拒绝；
  - 装配出的绑定交给 session，调查因此成为委派树的第 0 代父级；
  - 缺省（`None`）与未声明时行为完全不变。
  - 回调类型：`Initial`（正文 → 流程状态，失败即 `invalid-input`）、`Progress`（借用 checkpoint → JSON 业务投影；initial 与显式 save 已原批接入）、`Advance`（检查点副本 + `WorkflowContext` → 装箱 future）、`ValidateOutput`（输出 + 状态 → 交付结果）。
  - 回调签名引用公开句柄 `WorkflowContext`，因此本模块依赖 [core/execution](../core/execution/workflow/README.md) 的句柄类型而不依赖其执行路径。
- `define_loop_channel(channel)`（F8/F7b）：固定间隔的流程声明，沿用 workflow 的命名配置与回调类型（`Initial`/`Progress`/`Advance`/`ValidateOutput`）。
  - 校验 name 形状、version 非空、`interval_ms` 为正的安全整数（否则 `invalid-channel`）、命名配置批量复用 `define_workflow_channel` 的冻结规则（见上），
  - 以及轮限额 `timeout_ms`/`max_model_calls`/`max_tool_calls`（正的安全整数或省略，否则 `invalid-limits`）与 `max_concurrent_tools`（单批普通工具并发上限，正安全整数或省略、缺省有效值为1，否则 `invalid-limits`）。
  - 可选 `delegation` 字段与 workflow 同形、同一份 `define_delegation` 规则（上限错误同码 `invalid-delegation`，未注册的目标工具名在装配时同 `invalid-channel` 拒绝）：`as_workflow()` 投影带着它，每轮调查因此是该委派树第 0 代父级，停止/失败/恢复按 workflow 同一批级联收束轮内子树；缺省（`None`）与未声明时行为完全不变。
  - 排队、插入、打断、手动压缩这类别的 channel 的声明在此不可表达，因此不会被静默忽略。
  - 运行语义见 [session/loop.rs](../session/loop.rs) 与 [core/execution/loop](../core/execution/loop/README.md)。
- `validate_provider(value)`：校验宿主 provider JSON（id/type/baseUrl/auth/models/outputLimitField，含 `wireModelId`、正整数限额、模型 id 去重）并返回独立副本。
  - `contextTokens`、`maxOutputTokens` 与可选 `streamByteLimit` 只接受 JSON 整数（`config_integer`：`as_u64` 且不超过安全整数）；布尔、浮点（含小数部分为 0 的 `8192.0` / `8192e0`）与 `2^53` 及以上都是 `invalid-model` 400。
  - `streamByteLimit` 缺省不写入，出现时还须落在 1 到 64 MiB；它只声明传输字节上限，不改变语义正文上限。
  - usage 回包不走这条判定。
- `http_url(value)`（`provider.rs` 内，`invalid-provider-url` 400）：
  - `baseUrl` 的取值集按根合同[「baseUrl 的可观察取值集合」](../../../openspec/specs/model-catalog/spec.md)收敛。
  - **拒绝**：非字符串；不可解析；
  - 协议不是 `http`/`https`；
  - userinfo、query 或 fragment（**含空的**，`https://h/v1?`、`http://@h/`）；
  - 缺 authority（`http:/example`、`http:///example`、`//h/v1`）；
  - 端口越界或非数字；U+0000–U+0020 与空格；
  - RFC 3986 不允许的字符或转义——反斜杠、U+007F、U+0080–U+009F、NBSP、零宽 U+200B–U+200E 与 U+FEFF、非法百分号转义（`%` 后非两位十六进制）。
  - **接受**：IDN 地址（host 位置非 ASCII 保持可接受，不按正向允许集收敛），以及语义上完整的两位十六进制转义（`%20`/`%AF` 不被解码或重编码）。
  - **判定落在原始串上**：`url` crate 是修复型解析器——
  - 它会把 `http:/example` 的第一段路径提升成 host、把 `http://@h/` 的空 userinfo 读成不存在、把 `\` 读成分隔符、把 DEL/C1/NBSP 百分号编码、把 host 位置的 U+200B–U+200E 与 U+FEFF 直接丢弃，
  - 而协议层用原始串组合地址（[`llm/chat_completions.rs`](../llm/chat_completions.rs) 补 `/` 后再解析并 join）。
  - 因此原始串看不出的部分（端口、IPv6 字面量、解析器拒绝的 host）才交给解析判定，其余一律先按原始串判。
  - 合法值原样保留，不做规范化改写。
  - 验证见 [`tests/provider_baseurl.rs`](../../tests/provider_baseurl.rs)。
- `split_model(model)`：拆出目录身份的两部分。
- `define_delegation(declaration)`（F7）：校验并冻结委派声明（[interactive_channel](interactive_channel.rs)、[workflow_channel](workflow_channel.rs) 与 [loop_channel](loop_channel.rs) 的 `delegation` 字段共用它）——
  - `max_generation` 为非负安全整数、`max_children` 为正（缺省 0 即无效声明）、目标名合法唯一并复用 workflow 命名配置的冻结规则，且每个目标必须声明 `end` schema（child 完成只能来自有效 end 候选）；
  - 形状/边界错误 → `invalid-delegation`。
  - targets 可为空（不存在合法创建目标）。
  - 运行语义见 [core/conversation/delegation](../core/conversation/delegation/README.md)。

- 跨语言对齐（workflow 与 loop 委派的声明与运行语义）：
  - `WorkflowChannel` 与 `LoopChannel` 都可**声明**委派并通过与 interactive 同一套校验与装配，装配出的绑定**交给** session，因此 workflow 调查与 loop 每轮调查都是委派树的第 0 代父级——
  - 工具面注入 `conversation_*` 协调工具（按 `maxGeneration` 裁剪）、child 归属各调查、`end` 候选在 child 收尾后才提交、取消与恢复收束整棵子树。
  - loop 轮经 `as_workflow()` 投影走同一条执行链，轮调查的父级语义与 workflow 同形；每轮各自拥有自己的子树，轮的调度/期限语义不变。
  - 声明与装配验证见 [`tests/workflow_delegation_decl.rs`](../../tests/workflow_delegation_decl.rs)，
  - workflow 运行语义验证见 [`tests/workflow_delegation.rs`](../../tests/workflow_delegation.rs)，
  - loop 运行语义验证见 [`tests/loop.rs`](../../tests/loop.rs) 的委派组；
  - 配置与委派目标的工具声明三态见 [`tests/tool_declaration_layers.rs`](../../tests/tool_declaration_layers.rs)；
  - 执行接线在 [core/execution/workflow](../core/execution/workflow/README.md)、[core/execution/loop](../core/execution/loop/README.md) 与 [core/conversation/delegation](../core/conversation/delegation/README.md)。

- 公开配置面(`close-contract-gaps` D1/D2,[configuration.rs](configuration.rs)):
  - 四个 `define_*_channel` 都接受可选 `configuration`(缺省不开放)。
  - 装配期冻结成 `{options, values}` 快照:选择器只能是该 kind 的真实采样位置(generation `generate`、interactive `main`、workflow/loop 命名配置名与 `delegate:<target>`),指令预设只留 `{label}`,knowledge 只留 ID,每个开放字段的 `value` 是该位置的宿主默认。
  - 未知字段、未声明选择器、缺上限,以及容纳不下宿主默认值的范围都是 `invalid-configuration`/400;私有指令正文与 knowledge 目录不留在快照里。
  - generation/interactive 另在声明期把预设正文捕获进 `InstructionPresets`(`channel.instruction_presets`,Debug 也不显示正文),派发时按输入已固定的预设 id 取文本;流程 kind 的命名配置选择器不重建系统前缀,因此不保留这份表。
  - 四种 channel 都在冻结前用 `capture_knowledge` 把 skills 目录和 `ids` 是否省略留在 `knowledge` 上(Debug 不打印目录);声明期不读目录。
  - 省略 `ids` 时公开快照先是空列表,新 session 初始化再用发现到的 id 替换记录里的那一份。
  - `Channel::configuration()` 交回快照,`create_session` 把它写进 session 初始化记录。
  - 同模块的 `accept_explicit`/`project_values` 校验 PUT 的完整替换并把它叠加到快照默认值上(D2),`EXPLICIT_KEY`/`branch_explicit_id` 固定稀疏显式层的日志键。
  - 装配期会对同一份 channel 再校验一次:已冻结快照没有目录,第二次装配保留第一次捕获的 `knowledge`,冻结对自己的输出仍然幂等。

- 配置选择基于有效工具交集(根合同[「配置选择基于有效工具交集」](../../../openspec/specs/session-configuration/spec.md)):`tools` 选项按该 conversation **真正拥有**的用户工具投影,而不只是它自己声明过的名字。
  - 声明期的 `freeze_surface(channel, declaration, None)` 只有三态声明:`generation` 的 `generate` 没有用户工具(打开 `tools` 是 `invalid-configuration`),省略 `tools` 的位置继承面未知(声明期**不投影**该选项,也不再拒绝声明),显式 `[]`/名单按自身声明校验并投影。
  - interactive/workflow/loop 因此在首次冻结前把声明原文留在 `channel.configuration_declaration`(`ConfigurationDeclaration`,深拷贝、Debug 脱敏、不进日志),
  - 装配在绑定解析后用它再冻结一次:`freeze_surface(channel, declaration, Some(&ToolFaces))` 的 `effective` 按选择器给出已解析的用户工具名(`main` = channel 已解析工具,命名配置与 `delegate:<target>` = 各自绑定的工具面),
  - 选项只留仍在面内且宿主声明过的名字,
  - 宿主默认就是该面;其余四节与声明期一致。
  - 重建只改采纳副本,声明期快照与只取声明名的 `availableHash` 都不动,已在 session 记录里的创建快照也不受影响(重建点见 [server](../server/README.md))。
  - generation 没有工具选择器,因此不保留声明原文。
  - 验证见 crate 内 [`src/server/configuration_tool_intersection_tests.rs`](../server/configuration_tool_intersection_tests.rs) 与 [`tests/tool_declaration_layers.rs`](../../tests/tool_declaration_layers.rs)。

## 业务进度声明的当前边界

- workflow 与 loop 均可声明 `progress: Option<Progress>`，`None` 表示未声明；crate root 导出 `Progress = Arc<dyn Fn(&Value) -> Result<Value> + Send + Sync>`，其中 Result 使用官方 `Error`。
- Rust 静态类型约束同步 callable 与 JSON Value，不增加动态 noncallable 校验或异步支持。
- `Clone` 保留原 Arc，Debug 只显示是否声明；`LoopChannel::as_workflow()` 与 `Channel::flow()` 保留相同 Arc，声明校验、server/session 装配均不调用回调。

- initial 与显式 save 已接入原批业务投影：
  - workflow 首输入与 loop 每轮在锁外执行 initial/progress，完整 checkpoint 和投影随 input/loop schedule 同批保存；save 在原 invocation gate→state 内准备 prospective checkpoint 和原 workflow record 版本，两锁外求值，再在原资格门与同一 record 版本内同批采用。
  - 不按 Value 内容或 session 全局 seq 判断旧投影，版本改变即拒绝、不重跑；None 的 save 保留原最新合并路径。
  - checkpoint 独立副本与 initial/progress 数据隔离由写入所有者负责，普通 Error 保留、仅 progress panic 映射 `invalid-progress`；声明层不读取回调结果，装配和读取不求值。
  - request 缓存、调查候选和 finish 保留最近已提交投影；cold/恢复准备/continuation 不重算，后续合法 save 才更新投影。
  - 当前不包含进度观察流或跨语言阶段门验收。
  - 共同边界见 [F11 输入设计](../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-inputs.md)。
  - 本次为初次 `0.1.0` 发布前已允许的源代码破坏性更新，所有 workflow/loop struct literals 必须补 `progress`（无声明填 `None`），包和 schema 版本不变。
  - 验证见 [`progress_declaration.rs`](../../tests/progress_declaration.rs)。

## 文件

文件 | 当前功能

- [`channel.rs`](channel.rs)
  - `Channel` 枚举与访问器、`is_interactive`/`is_workflow`/`is_loop`/`is_flow`/`workflow`/`loop_channel`/`flow`/`delegation`/`instruction_preset`（按输入固定的预设 id 取私有正文；流程 kind 没有）、
  - `max_concurrent_tools`（interactive/workflow/loop 共用的委派声明入口）、
  - `From` 转换、`define_channel` 按 kind 分派校验（含自检）；
  - 公开配置面 `configuration` 字段与冻结见 [configuration.rs](configuration.rs)，装配重建读 `declared_configuration`、写 `set_configuration`（crate 内）。
- [`configuration.rs`](configuration.rs)
  - 公开配置面(D1/D2):
  - `freeze_surface` 校验 channel 的 `configuration` 声明并冻结 `{options, values}` 快照(选择器、范围、预设 label、宿主默认;对装配期的再次校验幂等;可选 `effective: Option<&ToolFaces>` 按有效工具面投影 `tools` 选项与默认)、
  - `ToolFace` 三态(无用户工具/省略待装配/已知名单)、
  - `ToolFaces` 类型、`accept_explicit` 校验 PUT 的完整替换、
  - `project_values` 把稀疏显式层叠加到快照默认值；
  - `InstructionPresets`/`capture_instruction_presets` 在冻结前把预设正文留在 channel 上(不进快照、不进日志、Debug 脱敏)，
  - `ConfigurationDeclaration` 保留声明原文供装配重建(Debug 脱敏)，
  - `KnowledgeCapture`/`capture_knowledge` 只记下目录与 `ids` 是否省略(不读目录)，
  - `EXPLICIT_KEY`/`branch_explicit_id`/`SNAPSHOT_FIELD` 固定记录键。
- [`generation_channel.rs`](generation_channel.rs)
  - `GenerationChannel` 声明值（`Clone`/`Default` + 手写 `Debug`，含输出上限、执行期限 `timeout_ms` 与声明期捕获的私有 `instruction_presets`）、`ReadOutput` 输出校验回调类型、`define_generation_channel` 校验工厂与 `kind()`；
  - `valid_name` 供两种 channel 共用；
  - 公开配置面 `configuration` 字段与冻结见 [configuration.rs](configuration.rs)。
- [`interactive_channel.rs`](interactive_channel.rs)
  - `InteractiveChannel` 声明值（`Clone`/`Debug`，含 `timeout_ms`、`max_queued_inputs`、`max_tool_calls`/`max_concurrent_tools`、`tools` 与声明期捕获的私有 `instruction_presets`/`configuration_declaration`）、
  - `define_interactive_channel` 校验工厂与 `kind()`（含自检）；
  - 公开配置面 `configuration` 字段与冻结见 [configuration.rs](configuration.rs)。
- [`tool.rs`](tool.rs)
  - `ToolDefinition` 声明值（`Clone` + 手写 `Debug`）、`Parse`/`Execute`/`ToModel` 回调类型、`Replay` 枚举、`RESERVED_TOOL_NAMES` 与 `define_tool` 校验工厂（含自检）。
- [`mcp_tool.rs`](mcp_tool.rs)
  - `McpToolSource` 与 `define_mcp_tools`：
  - 惰性声明、显式 `connect`、已列出工具到 `ToolDefinition` 的转换（0.1.0 schema 子集、`call_tool`、稳定 `sources`、`replay = Unsafe`）。
- [`loop_channel.rs`](loop_channel.rs)
  - `LoopChannel` 声明值（手写 `Debug`，含 `interval_ms`、单轮限额、`max_concurrent_tools` 与可选 `delegation`）、
  - `define_loop_channel` 校验工厂（委派声明转给 `define_delegation`）、
  - `configuration(name)`/`interval()` 与 `as_workflow()` 流程投影（委派声明与配置声明原文随投影交给执行链与装配；F8/F7b，含自检）；
  - 公开配置面 `configuration` 字段与冻结见 [configuration.rs](configuration.rs)。
- [`workflow_channel.rs`](workflow_channel.rs)
  - `WorkflowChannel`/`WorkflowConfiguration` 声明值（手写 `Debug`，含可选 `delegation` 与 `max_concurrent_tools` 声明；配置的 `tools` 是三态 `Option<Vec<String>>`：省略/显式空/显式名单）、
  - `Initial`/`Progress`/`Advance`/`ValidateOutput` 回调类型、
  - `define_workflow_channel` 校验工厂（委派声明转给 `define_delegation`）、
  - `configuration(name)` 与 `delegation()` 查找；
  - `freeze_configurations`/`valid_limit`/`frozen` 供 loop 与委派复用（含自检）；
  - 公开配置面 `configuration` 字段、声明原文 `configuration_declaration` 与冻结见 [configuration.rs](configuration.rs)。
- [`delegation.rs`](delegation.rs)
  - `Delegation` 声明值（`max_generation`/`max_children`/`targets`）与 `define_delegation` 校验工厂、`target(name)` 查找（F7，含自检）。
- [`provider.rs`](provider.rs)
  - `split_model`、`validate_provider` 与 `baseUrl` 取值集校验 `http_url`（含 `illegal_character`/`illegal_percent_escape`/`raw_authority` 三条原始串判定）。
  - 声明期限额用 `config_integer`（只接受 JSON 整数）；`safe_integer` 只服务 usage 回包，小数部分为 0 的浮点在那里仍是同一个安全整数。
  - 另有 `valid_max_concurrent_tools` 可选并发上限校验。

## 共同合同

- [根 openspec](../../../openspec/) ·
  - [model-catalog](../../../openspec/specs/model-catalog/spec.md) ·
  - [generation-channel](../../../openspec/specs/generation-channel/spec.md) ·
  - [interactive-channel](../../../openspec/specs/interactive-channel/spec.md) ·
  - [workflow-channel](../../../openspec/specs/workflow-channel/spec.md) ·
  - [loop-channel](../../../openspec/specs/loop-channel/spec.md) ·
  - [conversation-delegation](../../../openspec/specs/conversation-delegation/spec.md) ·
  - [session-configuration](../../../openspec/specs/session-configuration/spec.md)

[上一级](../README.md)