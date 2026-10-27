# TypeScript Journal 候选与校验成本

## Why

64 轮真实 interactive fixture 的 386 条记录，每次提交复制两份全记录 Map 和 timeline 索引 Map，完整校验还展开 28950 条记录并反复还原旧冻结前缀。现有不可变 RecordTree 已能表达候选，继续全量复制与检查不能由消息索引的局部访问成本解释。

## What Changes

- 热候选与 timeline 节点、分支、回执和 input-head 索引使用现有 RecordTree 共享 root。
- 将热校验分成独立约束，按实际 key、缺失 key、存在性和分组依赖反向重查；冻结 payload 与动态 owner/attempt 关系分开。
- 保留完整校验供逐行冷重建和独立物化差分；访问、分配、校验耗时和真实 JSONL 写入分别记录。

## Capabilities

### Modified Capabilities

- `native-runtime`：不可变候选、校验反向依赖与原子发布的原生约束。

## Impact

仅改变 TypeScript 内部存储与校验。共同等价性由[根 change](../../../../../openspec/changes/archive/2026-10-27-optimize-journal-candidate-validation/proposal.md)约束；HTTP、公开 SDK、JSONL、错误、当前授权和停止优先级均不变，版本维持 0.1.0。不引入产品开关、磁盘索引或启动快照。
