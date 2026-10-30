# 通过 stream 和历史呈现 provider reasoning 内容块

## Why

对应 SDK 需求清单第 6 项：当前正文流只有普通文本，无法表示 provider 返回的 reasoning 内容；调用方无法准确呈现其已明确提供的内容块。

前置：现有 generation/interactive 流、请求 attempt 持久化和正文历史合同。本 change 与 activity 投影可独立推进；两者只共享既有提交及 SSE 边界。最小首版只实现 Grow current 中已确认的 Chat Completions reasoning 内容块，不推断其他 provider 协议语义。

## What Changes

- 在 provider adapter 输出中保留有类型的 text/reasoning blocks。
- attempt 临时预览、被接受响应的完整持久内容、SSE 增量和历史读取使用可区分 block 类型。
- retry 丢弃未接受 attempt 的临时块；accepted response 按同一提交持久化。
- 摘要、签名和 opaque 数据分别保留/忽略为非展示内容，不误标为 reasoning text；无 reasoning 时不合成内容。

## Capabilities

### Modified Capabilities

- `generation-channel`：正文流可带 provider 明确提供的 reasoning 内容块。
- `interactive-channel`：会话流与持久历史保留内容块类型及 attempt 接受边界。
- `session-service`：按原 requestRef 受控读取已提交模型响应，覆盖没有 conversation 的请求。

## Impact

公开 SSE/history 内容结构扩展；仅针对支持且明确提供该字段的 Chat Completions 响应，不包含模型思维内容推断、跨 provider 统一解析或任何隐藏数据解密。0.1.0 首发版本不变，不登记新 schema。
