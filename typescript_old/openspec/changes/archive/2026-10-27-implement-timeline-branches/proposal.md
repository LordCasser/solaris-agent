# TypeScript timeline 分支与历史索引

## Why

承接根 `add-timeline-branch-rewind` 的共同合同，在 Node.js 单行 JSONL 与 Promise 提交队列中保留分支、历史记录版本和冻结模型请求。

## What Changes

- JSONL 批次保存独立 head、前驱、branch 与完整安全点；rewind 控制批次原子冻结、分叉并保存幂等回执。
- 历史记录版本以共享 AVL root 保留，消息以平衡分块序列与稀疏输入、停止说明和具体工具引用索引读取；候选完整写入后发布。
- Session 显式接收 branchId，workflow 通过新 requestId 续行，公开 HTTP/SSE 和打包产物使用同一 core。

## Capabilities

### Modified Capabilities

- `native-runtime`：Node 持久版本、范围投影、分支执行资格和 SDK 拼写约束。

## Impact

初始整体与包版本仍为 `0.1.0`。日志格式不向旧的线性 session 格式提供兼容适配；既有卷应离线保留，不用新格式原地续写。共同可观察行为由根 change 维护，本 change 不复制行为规格。
