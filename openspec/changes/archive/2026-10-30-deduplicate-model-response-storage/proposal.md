## Why

[R02](../../../../docs/reviews/sdk-updates/README.md) 证明合法的 300,000 bytes 模型正文能通过默认协议，却因完成批次中的重复正文触发 `record-too-large`。持久化模型结果本身也同时保存 text 和 text blocks，不能只修最终批次。

## What Changes

- 模型响应正文采用一份不可变的持久表示，历史消息、turn 和输入终态通过原响应事实投影公开内容。
- 不提高 Journal 单批上限，不降低模型正文或协议既有上限；合法正文不会因内部重复表示而变成业务失败。
- 保留 text、顺序 blocks、工具配对和冻结历史的公开行为，覆盖冷打开、恢复、后续上下文及分支读取。

## Impact

这是内部持久表示修复，三语言采用本语言的实现。公共 API/schema 和首次正式发布前的包版本保持 0.1.0。依赖 [repair-sdk-read-lifecycle](../2026-10-30-repair-sdk-read-lifecycle/proposal.md) 完成后推进。
