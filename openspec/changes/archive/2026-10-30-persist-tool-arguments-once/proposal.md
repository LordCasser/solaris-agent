## Why

[修复追审F02](../../../../docs/reviews/sdk-repair-followup/README.md)证明合法工具响应仍因assistant.toolCalls、call.rawArguments及conversation合批而超1MiB。490,000字节参数在TS/Rust失败，Python临界点不同。

## What Changes

- 原模型结果成为toolCalls与原始arguments的唯一持久来源，消息及ToolCall引用原请求和provider调用身份。
- 扩展现有响应artifact/Journal编码及冷还原；解析后的参数仍是独立执行快照，大值复用现有artifact，不能恢复时重跑parse。
- 默认协议范围内的大工具参数、转义、多调用、事实分片、失败与恢复在三语言一致；不提高Journal上限或降低原wire/输出上限。

## Impact

依赖[恢复身份修复](../2026-10-30-bind-recovery-snapshot-identity/proposal.md)完成后推进。公共接口/DTO不变，内部编码按语言实现；包与schema保持首次发布前0.1.0。
