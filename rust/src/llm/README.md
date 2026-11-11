# llm：单次模型协议调用

`llm/` 负责一次模型 wire 编码、发送与流解码：核心先冻结逻辑内容，这一层只发一次并解码事件。

## 架构位置与职责边界

职责参照 [arch_example/llm](../../../arch_example/llm/README.md)。协议层不重读 timeline、不选择其他模型、不提交业务成功；重试裁决与 attempt 计量归 [core/model](../core/model/README.md)，provider 与模型目录归 [definitions](../definitions/README.md)。

父模块声明在 crate 根相邻的 [../llm.rs](../llm.rs)，本目录不含 `mod.rs`。

## 当前功能

F1 已落地：

- `Protocol` trait（`async fn stream(&self, request: Value) -> Result<ModelStream>`）是可注入的发送面：入参 `{provider, payload, secret}`，产出 delta/usage/result 事件流，失败以 [`Error`](../errors.rs) 结束。测试用它注入替身。
- `ChatCompletions` 是默认实现：OpenAI 兼容 SSE 流式协议，含请求翻译、文本/reasoning 有序 blocks、usage 归一、工具调用解码与错误分类。解析器保留既有帧格式；输出上限已换成语义正文与传输流两套独立计量（见下）。

未实现：其他协议。`estimate_input_tokens` 是唯一估算入口，F10-1 起由 [context/compaction](../core/context/compaction.rs) 的保留尾部预算检查调用；本目录不保存估算结果。

## 文件

| 文件 | 当前功能 |
|---|---|
| [`chat_completions.rs`](chat_completions.rs) | `ChatCompletions` wire 实现、`estimate_input_tokens` 输入估算（wire 输入 UTF-8 字节数除以 3）、SSE 帧解析、usage/工具调用归一，以及语义/传输双上限。 |

语义正文（`content`、`reasoning_content`、工具 `arguments` 的 UTF-8 字节）与传输层读到的原始字节分开计量。语义上限是匹配模型的 `min(maxOutputTokens, contextTokens) × 4`，夹在 1–8 MiB；传输上限是 `max(4 MiB, 语义 × 8)`，封顶 64 MiB。模型条目的 `streamByteLimit`（正整数，≤ 64 MiB）只替换传输上限。超限分别是不可重试的 `model-output-too-large` 与 `model-stream-too-large`。单个 SSE 帧和未收齐残留超过 1 MiB 也是 `model-stream-too-large`。已解析的 usage 在失败前已经交给 attempt 观测，不因随后超限丢掉。匹配模型用请求里的 wire 名（`wireModelId`，否则 `id`）。

## 共同合同

- [根 openspec](../../../openspec/) · [输出正文与传输流各自有界](../../../openspec/specs/session-service/spec.md) · [generation-channel](../../../openspec/specs/generation-channel/spec.md)（Chat Completions typed reasoning 内容）

[上一级](../README.md)