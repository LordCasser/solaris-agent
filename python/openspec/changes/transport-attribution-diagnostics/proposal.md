# 传输失败的进程内归因

## Why

`{code:"transport"}` 把发送期异常、真实 HTTP ≥500、SSE 与非 SSE 的 transport 词表、错误对象里内嵌的 5xx，以及读流期间的非 `ModelError` 收成同一码。现场一次长失败事后分不出是哪一路，stdout 又是静默的。共同合同、公开分类和 `retryable` 都不该为此改变。

## What Changes

- `llm/transport_diagnostics.py`：每次 transport 失败默认向 stderr 写一行有界 JSON。模块内 `install_transport_diagnostics` 可替换该写入（`None` 恢复 stderr），供测试捕获。写失败被吞掉，不影响 attempt、usage 或终态。
- `source` 是封闭七类：`send-exception`、`http-response-5xx`、`sse-error-token`、`sse-embedded-status`、`non-sse-error-token`、`non-sse-embedded-status`、`stream-read-exception`。只有 `http-response-5xx` 表示真实传输层 5xx；错误对象里的数值状态记为 `sse-embedded-status` 或 `non-sse-embedded-status`。
- 字段只有 `source`、`elapsedMs`（自本次发送起）、`bytes`（协议层已有计数，可得才带）、`status`（仅 500–599 的整数，且仅真实 HTTP 5xx 与两类 embedded 来源带）。不带异常类名，不含响应体、帧、`error.message`、异常栈、URL/query、header、凭证或 token 原文。单行 JSON 不超过 256 字节。
- 不从包根导出，也不进入 `llm` 的 `__all__`。这是 Python 单语言变更。不改根合同。Rust 镜像不在本 change。
- 非 transport、主动取消与 deadline 不发。5xx 若已被抽样成 `context-overflow`，不伪记 transport。并发下只有阶段，没有请求身份。
- 读流时的 `UnicodeDecodeError` 在抛出 `ModelError("transport")` 之前记为 `stream-read-exception`。取消与 `asyncio.wait_for` 期限都表现为 `CancelledError`，原样传播，不记。

## Impact

- 无共同合同、错误码、`retryable`、attempt 或 Journal 形状变化。包版本保持 0.1.0。
- 语言行为记在 `llm/README.md` 与本 change。包根导出面不含诊断入口。不动根 spec，不动 TypeScript / Rust。
