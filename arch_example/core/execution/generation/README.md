# Generation

## 职责

- generation 把一个 session 的唯一业务输入变成一个经过输出校验的结果。
- 每项输入产生一个逻辑请求；网络重试可以登记多个 attempt，但继续使用原请求身份、冻结 payload、剩余重试额度和期限。
- session 负责持久接纳和停止裁决。
- 本目录负责声明及调用 generation 规则。
- 共享 sampler 固定模型身份、预算和 attempt，再由 endpoint 发送请求。
- 该流程不创建 conversation、turn 或工具调用。
- 输入和校验后的输出由 session 按原 requestId 保存并公开。

## 文件

- [`definition.py`](../../../definitions/generation_channel.py) · [文件设计](../../../definitions/generation_channel.md)　`GenerationChannel` 的渲染、验证和输出读取合同。
- [`generate.py`](generate.py) · [文件设计](generate.md)　执行一个已接纳输入，准备请求并验证完整结果。

## 公开 API

- 公开 API 的类型形态随语言变化：TypeScript 根入口导出 `defineGenerationChannel`，Python 导出 `define_generation_channel`，Rust 导出 `define_generation_channel`。
- 这些 API 不等于本示例的文件级接口。
- 详见各语言 [TypeScript](../../../../typescript/docs/architecture.md)、[Python](../../../../python/docs/architecture.md)、[Rust](../../../../rust/docs/architecture.md) 架构文档。

## 验证

- 验证时应区分逻辑请求与 attempt：模拟首次网络结果未提交便恢复，原 requestRef 仍只对应一个逻辑请求，attempt 用量各自保留。
- 随后返回截断正文，即使 JSON 可解析也不得交付成功。
- 可对照 [有界模型恢复/完整输出校验](../../../../openspec/specs/generation-channel/spec.md)、[usage attempt 归属](../../../../openspec/specs/usage-statistics/spec.md)、[TypeScript runtime tests](../../../../typescript/test/core.test.ts)、[Python runtime tests](../../../../python/tests/test_runtime.py) 和 [Rust runtime tests](../../../../rust/tests/runtime.rs)。

[上一级模块](../README.md) · [完整文件索引](../../../DIRECTORY.md)
