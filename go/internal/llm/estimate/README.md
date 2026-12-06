# `internal/llm/estimate` — 协议感知静态输入 Token 估算器（Layer 2, subRank 3）

本目录位于 L2 模型协议层第三级（`subRank = 3`），严守 `projection -> wire -> {chat, responses, anthropic} -> estimate` 有向无环图，零反向依赖，向下仅依赖标准库、L0 `internal/util`、L1 `internal/definitions` 与 L2 下游子包。

## 职责边界

- **统一可估算图片剥离与分块视觉预算（`EstimateImagePartTokens`）**：在调用协议编码器前统一统计并剥离 `user`/`tool`/`event` 消息中的全部可估算图片（涵盖内联 `data` 与卸载 `artifactRef`，零磁盘 I/O），在 `content == ""` 时将剩余 `text` parts 提升至 `content` 以防伴随文本丢失，按 `w > 0 && h > 0 ? min(2560, max(255, ceil(w/512)*ceil(h/512)*170 + 85)) : 1600` 计算视觉 Token 估算值。
- **协议感知文本估算（`EstimateInputTokens`）**：经 `definitions.ResolveEffectiveProvider` 解析有效协议类型并路由至 `chat.BuildWireInput`、`responses.BuildWireBody`（准确计入 `reasoningSummary` 与 `encrypted_content` 线负荷）或 `anthropic.BuildWireBody`，计算 `ceil(utf8Bytes(encodedJSON) / 3) + sum(imageTokens)`。

## 文件说明

| 文件 | 功能说明 |
| --- | --- |
| [estimate.go](estimate.go) | `DefaultVisionFallbackTokens`、`EstimateImagePartTokens` 与协议感知 `EstimateInputTokens` |
