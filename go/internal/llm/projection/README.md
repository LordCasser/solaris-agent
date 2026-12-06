# `internal/llm/projection` — L2 出站线级投影共享纯函数（Layer 2, subRank 0）

本目录位于 L2 模型协议层最底端（`subRank = 0`），仅依赖标准库、L0 `internal/util` 与 L1 `internal/definitions`，零 I/O、零 `unsafe`、零跨协议横向依赖，为 `wire`、`chat`、`responses`、`anthropic` 与 `estimate` 提供共享纯函数投影原语。

## 职责边界

- **尾部 Layer 7 通知剥离**：`StripTrailingLayer7Notices` 无条件剥离尾部连续的 `role == "event"` 且 `event` 属于 `definitions.Layer7NoticeNames`（`task_board_notice`、`tool_changes_notice`）的通知消息，并返回按原顺序保留的通知列表与 `NoticeTexts` 辅助函数。
- **原生事件线文本渲染**：`ProjectRuntimeEventText` 将 `compacted_context_anchor` 原文透传，其余原生 `role == "event"` 包装为 `<runtime_event name="...">{content}</runtime_event>`，绝不读取或序列化 `meta`。
- **实时与可估算图片校验**：`LiveImagePart` 与 `HasLiveImagePart` 严格要求 `type == "image"` 且 `mediaType`、`data` 均非空；`EstimableImagePart` 与 `HasEstimableImagePart` 匹配 `type == "image"`、非空 `mediaType` 以及非空 `data` 或 `artifactRef`（零磁盘 I/O，用于静态 Token 估算）。
- **助手文本提取**：`ExtractAssistantText` 拼接 `blocks` 中非空 `text` 块，当结果为空时回退顶层 `content`（空 `{"type":"text","text":""}` 绝不抑制回退）。
- **三参同源模型门控**：`IsSameOriginModel` 与 `ActiveModelKey` 统一校验 `(model, modelBindingHash)` 同源性，拦截跨模型及同键热切后的隐式推理重放。
- **跨协议工具 ID 映射**：`BuildProtocolToolIDMap`、`IsValidProtocolToolID`、`MapWireToolID` 仅扫描真实工具调用 ID，合规快路径零改写，不合规 ID 按遇到顺序确定性映射为 `tc_<sha256[:24]>`（冲突按 `_1`、`_2` 递增避让）。
- **非破坏性工具入参规范化**：`SanitizeWireToolArguments` 与 `SanitizeWireToolArgumentsAny` 对合法有限 RFC 8259 JSON 对象原样透传、非对象合法 JSON 包装为 `{"_value": parsed}`、畸形/截断/非有限（`NaN`/`Inf`）及不可 JSON 序列化值经 `fmt.Sprint` 回退并包装为 `{"_raw": TruncateUTF8Bytes(raw, 8192)}`（8,192 UTF-8 字节上限），绝不静默降级为 `{}`。

## 文件说明

| 文件 | 功能说明 |
| --- | --- |
| [projection.go](projection.go) | Layer 7 剥离、原生事件渲染、实时与可估算图片校验、助手文本提取、三参同源门控、跨协议工具 ID 确定性映射、工具参数非破坏性清洗与安全 JSON map 提取辅助 |
