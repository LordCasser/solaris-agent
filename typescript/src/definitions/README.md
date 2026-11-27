# `definitions/` — 公开装配声明与静态校验

`definitions/` 定义宿主应用向 SDK 声明的业务配置结构：四类通道（`generation`、`workflow`、`interactive`、`loop`）、模型服务商目录（`Provider`）、本机工具与 MCP 工具源、受监督委派拓扑（`delegation`）以及会话级有限配置选项（`configuration`）。

## 架构位置与职责边界

本模块处于装配声明层，不持有任何运行时状态、文件句柄或网络连接：

- **入口即校验与深拷贝隔离**：各 `define*` 工厂函数在构造声明对象时立即校验字段名称、数值范围与 JSON Schema 结构，并对 `limits`、`sampling`、`configurations`、`delegation`、`parameters`、`sources` 等嵌套数据执行深拷贝（回调函数保持引用），防止宿主在装配后原地修改外部对象污染运行时。
- **单向被消费**：[server/](../server/README.md) 在 `createAgentServer` 阶段组合校验本层声明并计算 `implementationHash`；[session/](../session/README.md) 与 [core/](../core/README.md) 在运行期消费冻结后的声明。

## 核心能力与校验规则

1. **四类通道声明**：
   - `defineGenerationChannel`：声明单次无工具生成通道（`name`、`version`、`model`、`instructions`、可选 `sampling`/`limits`/`configuration`/`readOutput`）。拒绝包含 `tools`、`maxToolCalls`、`maxQueuedInputs` 或 `maxConcurrentTools` 的非法字段。
   - `defineInteractiveChannel`：声明持续多轮主对话通道，支持声明用户工具上限 `tools`、`limits`（`timeoutMs`、`maxModelCalls`、`maxToolCalls`、`maxQueuedInputs`、`maxConcurrentTools`）、内嵌 `delegation` 与可选 `configuration`。开放 `configuration.limits.maxModelCalls` 时，根输入固定的上限覆盖主轮、同轮续采和受监督后代。完成输出是最终助手正文。可选 `background` 声明后台任务实验：省略关闭、`{}` 启用；`maxTasks` 接受 1..32 整数、省略由 runtime 应用默认 8，约束主对话与全部受监督 child 共用的名额；`allowDetach` 声明本通道任务是否允许归属切换。可选 `toolScheduling` 声明异步工具调度实验（项目 2）：省略保持原批次合同、`{}` 启用；`mode` 在装配时静态选择能力档位，`'overlap'` 为轻量异步档（并发重叠、微批合并、迟到结果交付与完成门，不追加调度字段、不挂载控制工具），`'control'` 为完整编排档且是省略时的默认值；`mode: 'control'` 与 `{}` 冻结为同一份声明。`serialTools` 列出不与其他普通工作重叠的宿主普通工具名，允许列 `load_skill`，`end`/`read_artifact`/`recall`/`search_tools`/`search_skills`/`conversation_*`/`background_task` 本已有序执行故拒绝，重复或非法名拒绝，空名单与 `{}` 等价；名字是否已注册且在通道 `tools` 范围由装配检查。策略（含档位）进入实现指纹与会话绑定，child 继承通道档位与 `serialTools` 同自身有效工具集的交集。
   - `defineWorkflowChannel`：声明由宿主 `initial`、`advance` 与可选 `progress` 驱动的分阶段工作流，包含具名对话配置表 `execute.configurations`（每项可配置 `model`、`instructions`、`sampling`、三态 `tools` 与调查必填的 `end` Schema）、通道级 `limits`（含 `timeoutMs`、`maxModelCalls`、`maxToolCalls`、`maxConcurrentTools`）、内嵌 `delegation` 与 `readOutput`。
   - `defineLoopChannel`：在复用 `workflow` 执行结构的基础上增加必填的正安全整数 `intervalMs`（固定触发间隔毫秒数），拒绝 `maxQueuedInputs`。
2. **受监督委派声明（`delegation`）**：校验 `{maxGeneration, maxChildren, targets}`。其中 `maxGeneration` 为非负安全整数，`maxChildren` 为正安全整数，`targets` 中的每个目标配置必须声明根类型为 `object` 的 `end` JSON Schema。
3. **本机与 MCP 工具声明**：
   - `defineTool`：校验工具名称格式（禁止占用 `end`、`read_artifact`、`recall`、`search_tools`、`search_skills`、`load_skill`、`conversation_create`/`observe`/`cancel`/`message` 以及后台工具保留名 `background_task` 这些系统保留名）、根为 `object` 的参数 Schema、`replay` 重放安全性（`safe` 或缺省 `unsafe`）以及静态/动态 `sources`。发现目录关闭时这两个技能名同样不能注册，MCP 刷新后的最终名字撞上它们也会拒绝。可选 `background` 声明后台执行资格：`foregroundTimeoutMs` 接受 100..60000、`maxLifetimeMs` 接受 1000..7200000，省略的期限由 runtime 应用默认 15000/1800000，声明层按有效值校验前台窗口须小于任务寿命；`allowDetach` 声明是否允许后续 `background_task(detach)` 归属切换；`kind: 'service'` 声明长寿进程，此时 `foregroundTimeoutMs` 只是启动窗口的告知点而非终止点，宿主须在 `execute` 内调用 `context.ready(value)` 报告真实就绪并让 Promise 持续到进程真实退出，其他 `kind` 值为 `invalid-tool`。冻结声明只保留已声明字段；`background_task` 本轮仅保留名字，不注册 registry 工具。
   - interactive 主通道、workflow/loop 具名配置和委派目标可与 `tools` 同级声明 `deferredTools`。省略和 `[]` 都不留下名单；重复、非法名和系统保留名在声明期拒绝。未注册或超出该位置静态普通工具上限的名字在装配期拒绝。该字段不进入会话 configuration 的 options/values。
   - `defineMcpTools`：声明 stdio MCP 工具源（`command`、可选 `env`、可选 `namePrefix`，以及按远端原名冻结的可选 `submitterAttestations`），提供 `connect()` 生命周期管理，并将远端工具转换为标准 `ToolDefinition`（标记 `replay: "unsafe"` 及 `mcp:<command>:<tool>` 来源）。未配置断言的工具保持原 `tools/call`；配置了策略的工具在派发时绑定提交者、经宿主签发后写入 `_meta`，并把成功文本投影后再交给证据管道。
4. **会话级有限配置选项（`configuration`）**：解析通道开放给会话动态选择的模型列表、采样温度范围、预设指令标签、本地技能目录（`knowledge`）、可发现技能 id（`discoverableSkills`）与共享调用预算上限，生成供持久化的公开配置快照（隐藏宿主私有预设正文、技能说明、目录路径和目录预算）。`discoverableSkills` 与 `knowledge` 分开；省略恢复宿主默认，`[]` 关闭发现。显式 id 先做当前 `read`，再报告是否在允许集里。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [channel.ts](channel.ts) | 定义 `Channel` 判别联合类型（`GenerationChannel \| InteractiveChannel \| WorkflowChannel \| LoopChannel`）。`readRecall` 解析 interactive、workflow、loop 可选的 `recall: {synthesis}`；generation 不接受该字段 |
| [configOptions.ts](configOptions.ts) | 定义 `Sampling` 与 `Limits` 类型、`CHANNEL_NAME` 正则，以及按通道类型白名单校验并深拷贝标量的 `readSampling` / `readLimits` |
| [configuration.ts](configuration.ts) | 定义会话级 `ConfigurationSurface`/`ConfigurationOptions`/`ConfigurationValues` 类型，实现声明解析、公开快照冻结（`freezeSurface`）、私有预设与知识目录分离（`captureInstructionPresets`/`captureKnowledge`）、可发现目录声明（`captureDiscoverable`/`keepDiscoverable`）以及 `configure` 显式层校验（`acceptExplicit`/`projectValues`）。可发现条目的说明和 `catalogBudgetTokens` 不进入公开快照 |
| [generationChannel.ts](generationChannel.ts) | 定义 `GenerationChannel` 类型与 `defineGenerationChannel` 声明工厂 |
| [interactiveChannel.ts](interactiveChannel.ts) | 定义 `InteractiveChannel`、`BackgroundDeclaration`、`ToolScheduling`/`ToolSchedulingMode` 类型与 `defineInteractiveChannel` 声明工厂。可选 `background` 声明后台任务实验：省略关闭、`{}` 启用，`maxTasks` 接受 1..32（runtime 默认 8），`allowDetach` 声明归属切换资格。可选 `toolScheduling` 声明项目 2 调度实验：省略关闭、`{}` 启用；`mode` 只接受 `'overlap'`/`'control'`，`'control'`（默认）冻结为省略形态，只有 `'overlap'` 写入声明与实现指纹；`serialTools` 冻结为与宿主对象无关的名单，空名单等价于 `{}` |
| [workflowChannel.ts](workflowChannel.ts) | 定义 `WorkflowChannel`、`WorkflowConfiguration`、`WorkflowProgress`、`WorkflowAdvance` 等类型与 `defineWorkflowChannel` 声明工厂，导出供 `loop` 复用的 `readExecute` 校验逻辑 |
| [loopChannel.ts](loopChannel.ts) | 定义 `LoopChannel` 类型与 `defineLoopChannel` 声明工厂 |
| [delegation.ts](delegation.ts) | 定义 `Delegation` 与 `DelegationBinding` 类型，实现 `parseDelegation` 结构与目标配置校验 |
| [provider.ts](provider.ts) | 定义 `Provider` 与 `ProviderModel`，在装配时校验并独立复制 Provider 声明。`modelBindingHash(model, provider, entry)` 对完整 key、选中条目及有效网关配置计算规范化 JSON 的 SHA-256，供冻结与恢复比对。指纹涵盖凭证引用，凭证轮换及其他模型条目的变化均与该指纹无关。`baseUrl` 与 `endpoint.url` 必须恰好提供一个，均沿用严格 HTTP/HTTPS URL 校验。`endpoint` 只接受 `url`、`query` 与 `headers`。静态映射使用可序列化的字符串，允许空 query 值。静态 header 按名称大小写无关检查唯一性、保留名及认证冲突，合法拼写原样保留。`auth.header` 仅用于 `x-api-key`，省略时沿用默认头。详见 [model-catalog 网关配置](../../../openspec/specs/model-catalog/spec.md#requirement-chat-completions-网关配置)。`splitModel` 精确拆分 `providerId/modelId`。 |
| [tool.ts](tool.ts) | 定义 `ToolDefinition`、`ToolContext`、`ToolBackground` 与系统保留工具名常量 `RESERVED_TOOL_NAMES`，提供 `defineTool` 与 `readDeferredNames`。`deferredTools` 的省略和空名单都表示全部直接展示。可选 `background` 声明工具后台执行资格，省略的期限按 runtime 默认 15000/1800000 校验有效前台窗口小于任务寿命；`system` 联合含 `'background-task'`，`background_task` 已列入保留名。获准后台执行的调用由 runtime 经 `ToolContext` 提供取消 `signal`、绝对 `expiresAt`（ISO 8601）和可选 `reportProgress(summary)`；声明 `kind: 'service'` 的调用另有一次性 `ready(value)`，是启动结果而非任务终态。`ToolContext.submitter` 复用 [session/input.ts](../session/input.ts) 的 `Submitter`；它和 `sessionId` 只在冻结主 turn 恰有一条可信提交者时出现 |
| [mcpTool.ts](mcpTool.ts) | 定义 `McpToolSource`、`defineMcpTools` 与可选 `McpSubmitterAttestation`，冻结按远端原名配置的签发/投影策略，连接后经 `convertFace` 转换为标准工具定义；受保护调用在出站前拒绝缺身份、签发失败和失效派发 |
