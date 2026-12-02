# `runtime/tools/` — 零同级依赖的工具基础设施（L4 底层）

`runtime/tools/` 提供所有领域工具、MCP 工具与系统内置工具共享的底层基础设施：参数与证据持久引用、多模态图片附件落盘、回执投影、JSON Schema 校验、单工具执行看门狗、`CallRecord` 编解码、可选 MCP stdio 客户端与工具源以及 `submit_turn_output` 门控工具。

## 架构位置与职责边界

本模块处于 [runtime/](../README.md) 最底层叶位置：向下仅依赖 L0/L1/L2，**不导入任何同级 `runtime/*` 子模块**（内部文件同样严格无环），被 [interaction.ts](../interaction.ts)、[scheduler/](../scheduler/README.md)、[context/](../context/README.md)、[sideband.ts](../sideband.ts)、[collaboration/](../collaboration/README.md)、[execution/](../execution/README.md) 与 [observation/](../../observation/README.md) 单向复用。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [watchdog.ts](watchdog.ts) | 零同级依赖叶工具：实现 Tier 2 单工具超时看门狗 `createToolWatchdog`（支持 `heartbeat()` 续期与父信号级联中止） |
| [records.ts](records.ts) | 定义 `MODEL_OUTPUT_BYTES` 常量与持久 `CallRecord`（含顶层 `callId`［向后兼容回退 `schedule.callId`］、`toolFingerprint`、`dispatchStarted`、`effectUncertain`、`schedule`［含 `delivered?: boolean`］、`evidence` 与 `receipt*`），提供 `callChange`、`parseCall`、`resolveCallId`、`ToolScheduleView` 与 `projectToolScheduleView` |
| [arguments.ts](arguments.ts) | 实现工具原始参数与 `prepared` 快照的 64 KiB 引用化（`argumentsRef`/`preparedRef`）、1 MiB 派发前上限校验（`prepare`、`referenceArguments`、`referencePrepared`、`originalPrepared`、`oversizedRaw`、`oversizedPrepared`）、严格 JSON 标记分类（`inspectRawArguments`/`inspectPreparedArtifactRef`）与防符号链接整文件 SHA-256 验签加载（`loadOffloadedRawArguments`/`loadOffloadedPrepared`，缺失或篡改报 `503 artifact-unavailable`） |
| [evidence.ts](evidence.ts) | 实现防符号链接与整文件 SHA-256 验签辅助 `readVerifiedRegularArtifact`（`lstatSync` + `O_NOFOLLOW` + `fstatSync`）、工具证据 8 KiB 内联/外部内容寻址 `.json` 落盘（`storeEvidence`、`evidenceValue`［缺失/符号链接/篡改/长度不符/JSON 损坏报 `503 artifact-unavailable`］、`addressDisplay`）、终态自封顶 `read_artifact` 严格 UTF-8 分页读取（`<= 8192` 真实 JSON 字节上限、含 `totalBytes`、限幅 `limit > 8192`、多字节单码点严格推进与 `404 artifact-not-found`）及 `artifactsDirOf` 路径解析 |
| [projection.ts](projection.ts) | 实现工具成功/失败回执的文本与多模态 `toModelParts` 投影（多文本段统一 `"\n"` 拼接并在超 `MODEL_OUTPUT_BYTES` 时经 `addressDisplay` 挂接 `p1.` `continuation` 同时保留全部图片块）及统一错误 JSON 编码 |
| [imageArtifact.ts](imageArtifact.ts) | 校验多模态图片 MIME/魔数/尺寸/20 MiB 上限，将 `> 8 KiB` 图片原子落盘为 `.bin` 附件，并在模型派发前按 `inputModalities` 还原 Base64 或降级占位符 |
| [schema.ts](schema.ts) | 实现面向工具参数的 JSON Schema 子集校验（`argumentViolation`）与结构化错误位置定位 |
| [mcp.ts](mcp.ts) | 可选 `@modelcontextprotocol/sdk` 动态 `import()` 加载边界，管理 stdio `McpConnection` 建连、工具拉取、在途调用排空与关闭 |
| [mcpTool.ts](mcpTool.ts) | 定义 `McpToolSource`、`defineMcpTools` 与 `convertFace`，持有 stdio MCP 连接并将远端工具转换为带 `kind: 'mcp'` 的标准 `ToolDefinition`（由包根 `src/index.ts` 导出） |
| [submitTurnOutput.ts](submitTurnOutput.ts) | 构造与执行 `strict`/`collaborative` 模式的 `submit_turn_output` 独占门控工具，使用 `watchdog.ts` 隔离 JSON Schema 与宿主异步 `validate` 回调 |
