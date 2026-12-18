# `internal/runtime/tools` — 运行时工具基础件、内置目录与派发复检层（L4.0 叶包）

本包位于 Solaris Go SDK 6 层无环 DAG 的 **L4.0 叶子子层**，仅依赖标准库、`github.com/santhosh-tekuri/jsonschema/v6`、L0（`internal/errors`、`internal/util`）、L1（`internal/definitions`、`internal/records`）、L2（`internal/storage`）与 L3（`internal/surface`），严禁向上或横向依赖 `prompts`、`scheduler`、`taskboard`、`host`、`context`、`interaction`、`sideband`、`collaboration`、`execution` 或 L5。

## 职责边界

- **JSON Schema 校验与缓存**：基于 `santhosh-tekuri/jsonschema/v6`（默认 Draft 2020-12，禁用外部文件/网络 `$ref` 加载器）以规范 JSON SHA-256 键缓存编译产物，保持 `json.Number` 精确语义（避免超过 `2^53` 的小数被 `float64` 舍入误判为 `integer`）。
- **参数持久化与 Commit 1 预算选型**：提供 `64 KiB`（按 `MarshalNoEscape({"raw": raw})` 防 `\u0000` 6 倍转义膨胀）参数外化存根读写与 `BatchAdmit` 行预算（`896 KiB` 扣减固定开销、单批 `384 KiB`、单调用 `256 KiB` 原样保留，溢出确定性降级为 Tier-1 `<= 8 KiB` 规范摘要或 Tier-2 极简骨架，确保 Commit 1 JSONL 行严格 `< 1 MiB`）。
- **内容寻址证据、`p1.` 续读与终态分页**：计算确定性生产者句柄 `p1.<sha256>`，管理 `<= 8 KiB` 内联 / `> 8 KiB` CAS 证据落盘，提供零二次产物、按 `SerializedInnerJSONBytes <= maxJSONBytes` 二分自限幅的 `EncodeArtifactPage` 与零 `pread` 授权读取 `ReadArtifactSlice`。
- **多模态图片校验与落盘**：校验 PNG/JPEG/WebP/GIF 四类魔数与像素尺寸（`1 B ..= 20 MiB`，`<= 8 KiB` 内联、`> 8 KiB` 原子落盘 `<sha256>.bin`），拒绝非法 Base64、`data:` URI、外链及越界载荷（`400 invalid-image`）。
- **自适应结果投影与有界错误回执**：支持上下文百分比限幅、`ToModelParts` 文本半预算（保留全部图片并通告完整 `limit`）、`load_skill` 溢出渐进裁剪、`<= 8,192 B` 有界错误回执（快路径截断 `code <= 256 B`，优先二分截断 `message` 保留结构化 `details`）及能力感知协作错误回执（`!canSpawn` 绝不推荐 `conversation_spawn`，`target-closed` 仅携带 `{ conversationId, retention, canAsk: true, closedAt? }` 零 `details.hint`）。
- **17 项内置工具目录与派发前 3 点复检**：构建全部 17 项系统内置工具的真实 Schema（与 `surface.CanonicalBuiltinToolOrder` 同源对齐）、装配出站 `[]map[string]any` 与 `toolFingerprints`、校验 `submit_turn_output` 并提供统一的 `tool-disabled` / `tool-changed` 派发前复检。

## 文件说明

| 文件 | 功能说明 |
| --- | --- |
| [schema.go](schema.go) | 基于 `jsonschema/v6` 的线程安全 SHA-256 缓存编译与校验器（`CompileSchema`、`ValidateSchemaDefinition`、`ValidateAgainstSchema`、`ArgumentViolation`），禁用外部 loader 并保留 `json.Number` 精度 |
| [arguments.go](arguments.go) | 参数上限与预算常量、`SerializedPrefix`、`MinimalArgumentSummary`、`SummarizeToolArguments`（将溢出/非有限 JSON 数字如 `1e999` 归类为 `_invalidJsonArguments`）、`SelectMessageToolArguments`、`PersistRawArguments`、`PersistPreparedArguments`、`ResolvePreparedReference`（外置 JSON 损坏统一返 `503 artifact-unavailable`）、`ReadVerifiedArgumentsArtifact` 与 `PrepareToolArguments`（超限统一返 `400 tool-arguments-too-large`） |
| [evidence.go](evidence.go) | `InlineEvidenceBytes = 8,192`、`ProducerRef`（`p1.<sha256>`）、`StoreEvidence`、`LoadEvidenceValue`、`AddressDisplay` / `AddressDisplayWithKind`、二分自限幅 `EncodeArtifactPage` 与跨对话访问授权 `ReadArtifactSlice` / `ValidateTransferredArtifactRefs` |
| [image_artifact.go](image_artifact.go) | `InlineImageBytes = 8,192` / `MaxImageBytes = 20 MiB`、PNG/GIF/JPEG/WebP 魔数与尺寸解析 `VerifyImageHeader`、`ValidateImagePart` / `ValidateImagePartJSON`、`PersistImagePart`、`LoadStoredImageBase64`、`OmittedImagePlaceholder` 与 `ModelSupportsImage` |
| [projection.go](projection.go) | 动态限幅与 `ToModelParts` 半预算投影 `ProjectToolResult`、统一 `p1.` 截断信封构造与 `load_skill` 溢出 4 阶段有界裁剪 `FormatSkillOverflowReceipt` |
| [records.go](records.go) | `CallKey` / `CallChange` / `CallRecordChange`、`ErrorContent`、`BoundedErrorReceiptAndRecord`（`code <= 256 B`、`message` 优先截断、`<= 8,192 B`）及能力感知协作错误 `CollaborationErrorReceipt` / `CollaborationErrorReceiptFromError`（空 `toolName` 安全兜底为 `"collaboration tool"`） |
| [builtin_catalog.go](builtin_catalog.go) | 全部 16 项非 `submit_turn_output` 内置系统工具 Schema 构造器（含 `search_tools` 互斥的查询与名称选择参数，与四语言对齐的平铺 3 模式 `recall_context` Schema：`additionalProperties: false`、9 键 `{ query, cursor, startUnitId, endUnitId, detail, messageIndex, callId, offset, limit }`、零顶层 `required`/`oneOf`/`anyOf`/`question`）、`ParseTerminateArguments`（严格 `additionalProperties: false` 且不做 `TrimSpace`）、`BuiltinToolCatalog`、`CanonicalBuiltinToolOrder` 与 `AllBuiltinTools` |
| [submit_turn_output.go](submit_turn_output.go) | `BuildSubmitTurnOutputTool`、`ValidateSubmitTurnOutput`（校验 `Profile.Completion.OutputSchema`）与支持宿主 `OutputValidate` 回调、超时与父上下文取消分类（`"cancelled"`）及精简接受回执（`{"accepted":true}`）的 `EvaluateTurnOutput` |
| [registry.go](registry.go) | 注入 17 项真实内置 Schema 与零 `pread` Journal 推导的 `ResolveEffectiveTools`、出站 Schema 与指纹装配 `AssembleOutboundToolSchemas`、3 点派发前复检 `CheckToolDispatchAllowed` / `RecheckDomainToolBeforeDispatch` 及持久化调用重放安全判定 `ReplayForTool` / `IsPersistedCallReplaySafe` |
| [tools_test.go](tools_test.go) | 覆盖 Schema 缓存与 `json.Number`、`\u0000` 膨胀外化与 `SelectMessageToolArguments`、`p1.` 续读分页重构、4 格式图片校验与落盘、10% 动态限幅与 `ToModelParts` 半预算、有界/协作错误回执、全部 17 项内置 Schema 及 3 点复检的单元测试 |
