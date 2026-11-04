# llm：单次模型协议调用

`llm/` 负责一次模型 wire 编码、发送与流解码：核心先冻结逻辑内容，这一层只发一次并解码事件。

## 架构位置与职责边界

职责参照 [arch_example/llm](../../../arch_example/llm/README.md)。协议层不重读 timeline、不选择其他模型、不提交业务成功；重试裁决与 attempt 计量归 [core/model](../core/model/README.md)，provider 与模型目录归 [definitions](../definitions/README.md)。

父模块声明在 crate 根相邻的 [../llm.rs](../llm.rs)，本目录不含 `mod.rs`。

## 当前功能

F1 已落地：

- `Protocol` trait（`async fn stream(&self, request: Value) -> Result<ModelStream>`）是可注入的发送面：入参 `{provider, payload, secret}`，产出 delta/usage/result 事件流，失败以 [`Error`](../errors.rs) 结束。测试用它注入替身。
- `ChatCompletions` 是默认实现：OpenAI 兼容 SSE 流式协议，含请求翻译、文本/reasoning 有序 blocks、usage 归一、工具调用解码与错误分类。代码**原样搬自 `rust_old/src/llm/chat_completions.rs`**，只改 crate 内导入路径；解析器是已验证代码，保留原风格未重构。

未实现：其他协议。`estimate_input_tokens` 是唯一估算入口，F10-1 起由 [context/compaction](../core/context/compaction.rs) 的保留尾部预算检查调用；本目录不保存估算结果。

## 文件

| 文件 | 当前功能 |
|---|---|
| [`chat_completions.rs`](chat_completions.rs) | `ChatCompletions` wire 实现、`estimate_input_tokens` 输入估算（wire 输入 UTF-8 字节数除以 3）、SSE 帧解析与 usage/工具调用归一。 |

## 共同合同

- [根 openspec](../../../openspec/) · [generation-channel](../../../openspec/specs/generation-channel/spec.md)（Chat Completions typed reasoning 内容）

[上一级](../README.md)