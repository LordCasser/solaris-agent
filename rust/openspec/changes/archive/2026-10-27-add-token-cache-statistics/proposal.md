# Rust 原 attempt 的 token 与缓存统计

## Why

实现根 [usage change](../../../../../openspec/changes/archive/2026-10-27-add-token-cache-statistics/proposal.md)，在 provider/model 身份完成后，从原 Attempt 与冻结请求投影统计，不建立累计用量账本。

## What Changes

- Attempt.final_fields 替代 usage_final，计数规范成共同安全整数，字段与最终确认原子合并。
- Chat Completions 映射 cache_write_tokens，合法 usage 与 choices=[] 才确认本帧实际报告字段。
- Session::usage(UsageOptions) 与 HTTP 统一输出 scope/snapshot/totals/byModel/byPurpose，读取完整物理 session。
- 基础读取固定 Records/seq 并复核授权，不受材料、模型目录、凭证或附件可执行性影响。

## Capabilities

### Modified Capabilities

- `native-runtime`：Rust Attempt 确认、Arc 统计投影与 Tokio 读取/提交所有权。

## Impact

保持 0.1.0、原日志唯一事实和 owned guard；不增加依赖、后台 actor、缓存计数账本、费用或其他查询维度。
