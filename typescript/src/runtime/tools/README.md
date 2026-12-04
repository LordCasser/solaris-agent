# `runtime/tools/` — 零同级依赖的工具基础设施（L4 底层）

`runtime/tools/` 提供所有领域工具、MCP 工具与系统内置工具共享的底层基础设施：参数与证据持久引用、多模态图片附件落盘、回执投影、JSON Schema 校验、单工具执行看门狗、`CallRecord` 编解码、可选 MCP stdio 客户端与工具源以及 `submit_turn_output` 门控工具。

## 架构位置与职责边界

本模块处于 [runtime/](../README.md) 最底层叶位置：向下仅依赖 L0/L1/L2，**不导入任何同级 `runtime/*` 子模块**（内部文件同样严格无环），被 [interaction.ts](../interaction.ts)、[scheduler/](../scheduler/README.md)、[context/](../context/README.md)、[sideband.ts](../sideband.ts)、[collaboration/](../collaboration/README.md)、[execution/](../execution/README.md) 与 [observation/](../../observation/README.md) 单向复用。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [watchdog.ts](watchdog.ts) | 零同级依赖叶工具：实现 Tier 2 单工具超时看门狗 `createToolWatchdog`（支持 `heartbeat()` 续期与父信号级联中止） |
| [records.ts](records.ts) | 定义 `MODEL_OUTPUT_BYTES`（`DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES = 65_536`）与持久 `CallRecord`（含顶层 `callId`［向后兼容回退 `schedule.callId`］、`toolFingerprint`、`dispatchStarted`、`effectUncertain`、`schedule`［含 `delivered?: boolean`，新提交不再写入冗余 `schedule.content`，`parseCallSchedule` 允许遗留 `schedule.content` 达 `MAX_TOOL_OUTPUT_BYTES` 序列化字节］、`evidence` 与 `receipt*`），提供 `callChange`、`parseCall`、`resolveCallId`、`resolveScheduledCallContent`、`isCallResultProducer`（同时识别 `receiptContent` 与历史 `schedule.content`）、`ToolScheduleView` 与 `projectToolScheduleView` |
| [arguments.ts](arguments.ts) | 实现工具原始参数与 `prepared` 快照的 64 KiB 引用化（`argumentsRef`/`preparedRef`）、1 MiB 派发前上限校验（`prepare`、`referenceArguments`、`referencePrepared`、`originalPrepared`、`oversizedRaw`、`oversizedPrepared`）、严格 JSON 标记分类（`inspectRawArguments`/`inspectPreparedArtifactRef`）、防符号链接整文件 SHA-256 验签加载（`loadOffloadedRawArguments`/`loadOffloadedPrepared`，缺失或篡改报 `503 artifact-unavailable`），以及面向 `conv:<cid>:msg:<idx>.toolCalls[].arguments` 的 v0.15.0 参数保真与摘要引擎（`minimalArgumentSummary`、`summarizeToolArguments`［UTF-8 码点序键排序、Tier-1 `<= 8,192` 序列化硬上限、`_omittedFields` 与 `_preview` 限界、均匀 `> 2 MiB` 处理］、`selectMessageToolArguments`［扣减实际 Commit 1 固定开销、单调用 `<= 256 KiB` 序列化字节且整批 `<= 384 KiB` 原文保真回放、超限确定性降级 Tier-1 → Tier-2］） |
| [evidence.ts](evidence.ts) | 实现防符号链接与整文件 SHA-256 验签辅助 `readVerifiedRegularArtifact`（`lstatSync` + `O_NOFOLLOW` + `fstatSync`）、工具证据 8 KiB 内联/外部内容寻址 `.json` 落盘（`storeEvidence`、`evidenceValue`［缺失/符号链接/篡改/长度不符/JSON 损坏报 `503 artifact-unavailable`］、`addressDisplay`）、终态自封顶 `read_artifact` 严格 UTF-8 分页读取（动态按调用上下文 `effectiveLimit`［独立回退 `65_536`］限幅并二分保证 `serializedInnerJsonBytes(encoded) <= maxJsonBytes`、内联 `{ value: page }` 零二次产物、多字节单码点严格推进与 `404 artifact-not-found`）及 `artifactsDirOf` 路径解析 |
| [projection.ts](projection.ts) | 实现上下文百分比感知（`effectiveLimit`）的工具成功/失败回执文本与多模态 `toModelParts` 投影（`toModelParts` 含 `parts` 时文本预算自动减半且续读提示仍宣告完整 `effectiveLimit`；`continuedText` 基于 `serializedInnerJsonBytes` 在 UTF-8 码点边界二分查找并输出 `"limit":<effectiveLimit>`；`projectedContent` 检测追加 `[artifact:<sha256>]` 越界时自动转入续读；`errorContent`/`boundedText` 独立封顶于 `ERROR_CONTENT_MAX_BYTES = 8_192` 序列化字节）；同时提供 `boundedErrorReceiptAndRecord`（先经 `sanitizeUtf8String` 净化 `code` 并在快路径亦强制 `<= 256` 序列化 UTF-8 字节，超限时先按码点二分截断 `message` 再丢弃 `details`）与 `collaborationErrorReceiptAndRecord`（为 `ModelError` 经 `publicDiagnostics` 脱敏、为 `conversation_ask`/`conversation_delegate`/`conversation_send`/`conversation_configure` 的 `target-closed`/`target-paused` 及 `max-active-children` 构造不含 `details.hint` 的能力感知简明 `error.message`） |
| [imageArtifact.ts](imageArtifact.ts) | 校验多模态图片 MIME/魔数/尺寸/20 MiB 上限，将 `> 8 KiB` 图片原子落盘为 `.bin` 附件，并在模型派发前按 `inputModalities` 还原 Base64 或降级占位符 |
| [schema.ts](schema.ts) | 实现面向工具参数与结构化输出（含 OpenAI `strict: true` Schema）的 JSON Schema 子集校验（`argumentViolation`），支持 `null` 类型、联合 `type: string[]`、`anyOf`、`additionalProperties: false` 与结构化错误位置定位 |
| [mcp.ts](mcp.ts) | 可选 `@modelcontextprotocol/sdk` 动态 `import()` 加载边界，管理 stdio `McpConnection` 建连、工具拉取、在途调用排空与关闭 |
| [mcpTool.ts](mcpTool.ts) | 定义 `McpToolSource`、`defineMcpTools` 与 `convertFace`，持有 stdio MCP 连接并将远端工具转换为带 `kind: 'mcp'` 的标准 `ToolDefinition`（由包根 `src/index.ts` 导出） |
| [submitTurnOutput.ts](submitTurnOutput.ts) | 构造与执行 `strict`/`collaborative` 模式的 `submit_turn_output` 独占门控工具，使用 `watchdog.ts` 隔离 JSON Schema 与宿主异步 `validate` 回调 |
