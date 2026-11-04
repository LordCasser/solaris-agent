# D-J04：固定 turn 的持久输入归属

## Why

核对 [Python D-J04](../../../../../python/openspec/changes/archive/2026-10-27-freeze-head-local-source-lookups/proposal.md) 时，Rust 的实际 full/hot Journal 也复现了来源身份漂移：新增 input 复用旧 turn，正文相同而 requestId/submissionId 不同，旧冻结摘要 payload 的来源块改变；旧 Arc 快照保持原身份，独立 cold 则采用新身份。无需 node 重写。

Rust 已通过 Arc COW 隔离索引快照；缺口是持久事实允许同一 turn 更换归属，不能只按正文相等判断来源相同。

## What Changes

- 旧 input 一旦绑定 turn，固定 turnId/requestId/submissionId，保留合法 parsed、状态和终态更新。
- 在共同 validator 核对当前候选和上个提交的 turn 持有者，拒绝同批或跨批 input alias 交换来源身份。
- 沿用已有索引，不增加来源账本、持久字段、产品开关或兼容层。

## Capabilities

### Modified Capabilities

- `native-runtime`：Rust 持久 turn 输入身份与冻结摘要来源，遵守根 [timeline 冻结合同](../../../../../openspec/specs/timeline-branches/spec.md)。

## Impact

公开 runtime 当前只为新 turn 分配新身份；内部 Journal 是 alias 复现入口。不修改公开 API、HTTP、JSONL、schema、依赖和初始 0.1.0 版本。本 change 与 D-J03 的 compaction 固定规则分别记录。
