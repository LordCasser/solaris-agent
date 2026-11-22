# `llm/` — 出向模型协议适配与流式解码

`llm/` 负责单次模型网络调用的协议编码、HTTP 发送、SSE 流式帧解析、语义与传输双字节上限控制、五项 Token 用量归一以及上游错误分类。

## 架构位置与职责边界

本模块处于最底层的网络出向边界，被 [core/model/](../core/model/README.md) 调用：

- **单次请求、零重试与按需导入依赖**：`ChatCompletions.stream(request)` 在函数内部按需导入可选依赖 `aiohttp`（若未安装则抛出不可重试的 `ModelError("unsupported-capability")`，并附固定安装提示 `details`）。每次调用仅发起一次 HTTP 请求并产出有序的 `delta`、`usage`、`result` 事件流，不在内部隐式重试，也不直接读写会话 `Journal`。
- **静态 Token 估算唯一入口**：导出 `estimate_input_tokens(request)`，按协议层实际待发送的 wire JSON UTF-8 字节数除以 3 向上取整（`ceil(bytes / 3)`），供请求冻结、阻塞压缩与 `ask` 预算检查共同调用。

## 核心能力

1. **Chat Completions 流式解码与工具调用组装（`chat_completions.py`）**：
   - 将冻结的逻辑消息（含多轮历史助手消息的 `reasoning_content` 与工具配对）和工具 JSON Schema 编码为 OpenAI 兼容 Chat Completions 流式请求（附加 `stream: true` 与 `stream_options: {"include_usage": True}`）。
   - 按已校验的 Provider 声明发送一次 POST，禁用重定向。`endpoint.url` 指定完整目标，`baseUrl` 作为附加 `chat/completions` 后缀的根地址。将 `endpoint.query` 编码为 UTF-8 查询参数，合并 `endpoint.headers` 与 SDK 协议头。Bearer 凭证使用 `Authorization`，原值凭证使用 `auth.header` 或默认的 `x-api-key`。[共同网关合同](../../../../openspec/specs/model-catalog/spec.md#requirement-chat-completions-网关配置)
   - 按序解析 SSE 数据帧，产出文本与推理增量（`delta`），按 `index` 拼装分片 `tool_calls`，并在流结束时归一化 `finish_reason`（若 `stop` 与至少一个结构完整的非空工具调用同时出现，自动将停止原因归一化为 `tools`；若为 `length` 则丢弃半截工具调用片段）。
2. **语义输出与传输流双字节上限**：
   - SDK 派发用冻结请求的完整 `provider/model` key，在已解析 Provider 上取精确目录项，并从 `ChatCompletions` 的私有边界交给解码器。语义窗口与 `streamByteLimit` 都来自这一项，与 `models` 的声明次序无关；同一 Provider 的两条目录项可以共用 wire 名。`payload['model']` 仍只写 wire 名。宿主协议保持 `stream({'provider', 'payload', 'secret'})`，目录项不进入该字典。
   - 直接调用 `stream` 且没有目录身份时，仅当 wire 名唯一对应一条目录项才采用该项。没有匹配或不止一条时不猜测，退回 payload 的输出上限，再退回地板。
   - **语义字节上限**：解码后的正文、推理文本与工具参数 UTF-8 字节总和受 `min(maxOutputTokens, contextTokens) × 4`（夹取在 1 MiB 至 8 MiB）限制，超限立即抛出不可重试的 `ModelError("model-output-too-large")`。
   - **传输流字节上限**：底层 `iter_chunked` 读取的原始网络字节总数受 `max(4 MiB, 语义上限 × 8)`（封顶 64 MiB，或由模型目录项 `streamByteLimit` 覆盖）限制，且单个 SSE 帧不得超过 1 MiB；超限立即抛出不可重试的 `ModelError("model-stream-too-large")`。
3. **五项 Token 用量归一与跨语言一致的错误分类**：
   - 将 `usage` 事件归一化为 `input`、`output`、`cacheRead`、`cacheWrite`、`reasoning` 与 `finalFields`（遇到布尔值、负数、非整数、超精度或未知字段报 `invalid-usage`）。
   - 依据 HTTP 状态码、2xx 非 SSE 响应体前 64 KiB JSON 错误对象以及 SSE 流内 `error` 帧，将失败统一归类为 `context-overflow`、`model-auth`、`rate-limit`（可重试）、`transport`（可重试）、`invalid-request`、`invalid-stream`、`model-error` 等稳定码；流内 `error` 帧命中 `model-error` 时仅保留合规 `upstream.type` token，绝不将上游自由文本 `message` 写入诊断详情。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [`__init__.py`](__init__.py) | 子包入口，重导出 `ChatCompletions` 与 `estimate_input_tokens` |
| [chat_completions.py](chat_completions.py) | 实现默认 `ChatCompletions` 协议适配器、SSE 帧解析器、双字节上限控制、五项 Token 用量折叠、错误分类器及 `estimate_input_tokens` 静态估算函数 |
| [transport_diagnostics.py](transport_diagnostics.py) | 模块内部传输归因诊断钩子：在发生 `transport` 归并错误时向 `stderr`（或测试替换 sink）输出单行只含封闭 `source`、`elapsedMs`、`bytes` 与 5xx `status` 的脱敏 JSON 记录 |
