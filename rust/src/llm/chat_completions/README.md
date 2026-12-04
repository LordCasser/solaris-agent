# `llm/chat_completions/` — Chat Completions 协议单元测试（L2）

本目录收录挂接在 [../chat_completions.rs](../chat_completions.rs) 下的 `#[cfg(test)]` 协议层单元测试。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [tests.rs](tests.rs) | Token 估算、同来源/同键异哈希 `reasoning_content` 门控与推理块回放、原生 `role: "event"` 线投影、目录模型匹配、2xx 非 SSE 错误对象分类、SSE `error` 帧分类、语义/传输双字节上限与纯 `ChatStreamDecoder` 中转兼容/严格性回归测试 |
