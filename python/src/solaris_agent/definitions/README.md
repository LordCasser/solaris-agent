# `definitions/` — 公开装配声明与静态校验

`definitions/` 定义宿主应用向 Python SDK 声明的业务配置结构：四类通道（`GenerationChannel`、`InteractiveChannel`、`WorkflowChannel`、`LoopChannel`）、模型服务商目录（`Provider`）、本机工具（`ToolDefinition`）与可选 MCP 工具源（`McpToolSource`）、受监督委派拓扑（`delegation`）以及会话级有限配置选项（`configuration`）。

## 架构位置与职责边界

本模块处于装配声明层，不持有任何运行时状态、文件句柄或网络连接：

- **入口即校验与深拷贝隔离**：各 `define_*` 工厂函数在构造声明对象时立即校验字段名称、数值范围与 JSON Schema 结构，并对 `limits`、`sampling`、`configurations`、`delegation`、`parameters`、`sources` 等嵌套数据执行深拷贝（回调函数保持引用），防止宿主在装配后原地修改外部字典或列表污染运行时。
- **单向被消费**：[server/](../server/README.md) 在 `create_agent_server` 阶段组合校验本层声明并计算 `implementationHash`；[session/](../session/README.md) 与 [core/](../core/README.md) 在运行期消费冻结后的声明。

## 核心能力与校验规则

1. **四类通道声明**：
   - `define_generation_channel`：声明无工具单次生成通道（`name`、`version`、`model`、`instructions`、可选 `sampling`/`limits`/`configuration`/`read_output`）。
   - `define_interactive_channel`：声明持续多轮主对话通道，支持声明用户工具上限 `tools`、延迟目录名单 `deferred_tools`（与 `tools` 同级；省略与空名单都表示全部直接展示）、`limits`（`timeoutMs`、`maxModelCalls`、`maxToolCalls`、`maxQueuedInputs`、`maxConcurrentTools`）、内嵌 `delegation` 与 `configuration`。开放 `configuration.limits.maxModelCalls` 后，根输入接纳时固定该次选择或宿主默认上限，整棵调查树共享余额。同轮打断后的新逻辑 answer 在冻结时占用一次。主轮以无工具调用的助手回复完成。
   - `define_workflow_channel`：声明由宿主 `initial`、`advance` 与可选同步 `progress` 驱动的分阶段工作流，包含命名配置映射表 `execute.configurations`（每项含 `model`、`instructions`、`sampling`、三态 `tools`、`deferredTools` 与调查必填的 `end` Schema）、通道级 `limits`（`timeoutMs`、`maxModelCalls`、`maxToolCalls`、`maxConcurrentTools`）、内嵌 `delegation`、`configuration` 与 `read_output`。
   - `define_loop_channel`：在复用 `workflow` 阶段执行结构的基础上增加必填的正安全整数 `interval_ms`（固定触发间隔毫秒数）。
2. **受监督委派声明（`delegation.py`）**：校验 `{"maxGeneration": >= 0, "maxChildren": >= 1, "targets": {...}}`，其中每个目标配置必须声明根类型为 `object` 的 `end` JSON Schema。
3. **本机工具与可选 MCP 工具源（`tool.py`、`mcp_tool.py`）**：
   - `define_tool`：校验工具名称（拒绝 `end`、`read_artifact`、`recall`、`search_tools`、`search_skills`、`load_skill` 及四个 `conversation_*` 系统保留名）、非空描述、根为 `object` 的参数 Schema、唯一非空 `sources`、`replay`（`safe` 或缺省 `unsafe`）及回调。MCP 前缀拼出保留名的转换同样拒绝，即使该部署关闭技能发现。
   - `read_deferred_names`：冻结 `deferredTools` 名单。省略与空名单都不留下字段；重复、非法名与系统保留名在声明期拒绝；未注册或超出该位置静态普通工具上限的名字在装配期拒绝（`invalid-channel`）。
   - interactive、workflow 与 loop 可选 `recall={"synthesis": bool}`。缺省与 `{synthesis: false}` 都只冻结证据召回；本段不采样。generation 出现该键即为 `invalid-channel`。
   - `define_mcp_tools`：惰性声明 stdio MCP 工具源（`command`、可选 `env`、`name_prefix`，以及按远端工具名冻结的可选 `submitter_attestations`），提供 `await source.connect()` 握手拉取远端工具清单并转换为标准 `ToolDefinition`。策略含固定 `audience` 与同步 `sign`、`project_result`；`tools/list` 不能改写它。签发返回后、出站之前，批次再核对停止与期限。未配置的工具保持原调用，也不走这道门。
4. **会话级有限配置选项（`configuration.py`）**：
   - `freeze_surface` 校验并冻结通道开放给会话动态选择的模型列表、采样温度范围、预设指令标签、本地技能目录（`knowledge`）、可发现技能目录（`discoverableSkills`，公开面只有 ID 队列）与输入树共享调用预算，在服务装配解析有效工具交集后重建 `tools` 候选集，并提供 `accept_explicit` / `project_values` / `resolve_selection` 处理配置替换与输入接纳冻结。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [`__init__.py`](__init__.py) | 子包入口，重导出通道工厂、工具工厂与 Provider 校验函数 |
| [generation_channel.py](generation_channel.py) | 定义 `GenerationChannel` 与 `define_generation_channel` 工厂，提供共享的名称、采样与正整数限额校验函数 |
| [interactive_channel.py](interactive_channel.py) | 定义 `InteractiveChannel` 与 `define_interactive_channel` 工厂 |
| [workflow_channel.py](workflow_channel.py) | 定义 `WorkflowChannel` 与 `define_workflow_channel` 工厂 |
| [loop_channel.py](loop_channel.py) | 定义 `LoopChannel` 与 `define_loop_channel` 工厂 |
| [configuration.py](configuration.py) | 定义 `WorkflowConfiguration`（含 `deferredTools`）与 `freeze_configuration`；实现会话级配置表面冻结 `freeze_surface`、预设与知识目录分离（`capture_instruction_presets`/`capture_knowledge`）、可发现目录声明（`capture_discoverable`/`keep_discoverable`：条目恰含 `{id,description,whenToUse}`、重复 ID 与空白元数据拒绝、`catalogBudgetTokens` 正整数缺省 512、与 `knowledge` 同在时禁止第二目录）以及 `configure` 显式层校验（`acceptExplicit`/`project_values`/`resolve_selection`）。`discoverableSkills` 进入 options/values 的只有 ID 队列，显式层按形状接受、成员资格由会话按当前读权另判。`deferredTools` 不进入 options/values 与显式层 |
| [delegation.py](delegation.py) | 实现 `freeze_delegation`：校验委派代数、子对话上限与目标配置映射 |
| [provider.py](provider.py) | `validate_provider` 在宿主装配时校验并复制 Provider 声明，要求 `baseUrl` 与 `endpoint.url` 恰好提供一个，校验 `endpoint.query`、`endpoint.headers`、`auth.header` 及头名冲突。`split_model` 拆分 `providerId/modelId`。`model_binding_hash` 根据完整 key、选中目录项与有效网关配置计算 SHA-256 指纹，归一等价缺省值和头名大小写。认证部分使用方案、有效头名和凭证引用。参见[共同网关合同](../../../../openspec/specs/model-catalog/spec.md#requirement-chat-completions-网关配置) |
| [tool.py](tool.py) | 定义 `ToolDefinition`、系统保留工具名常量（含 `search_skills`/`load_skill`：本机注册与经前缀映射的 MCP 列举/刷新一律拒绝）、`define_tool` 声明工厂与 `read_deferred_names`（`deferredTools` 名单的省略/空名单等价与声明期校验） |
| [mcp_tool.py](mcp_tool.py) | 定义 `McpToolSource` 与 `define_mcp_tools` 工厂，实现 `connect`、Schema 子集校验、`convert_face`，以及受保护工具在返回 `tools/call` 协程之前的同步签发与结果投影 |
