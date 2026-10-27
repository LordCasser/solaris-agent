# Python attempt 字段确认与 session usage

## Why

根 [usage-statistics](../../../../../openspec/changes/archive/2026-10-27-add-token-cache-statistics/specs/usage-statistics/spec.md) 定义已提交 usage 的逐字段确认、覆盖率和范围。它依赖先落地的 [provider/model](../2026-10-27-use-provider-model-identity/proposal.md)，不能把未知缓存当零或只扫描当前轮次。

## What Changes

原 attempt 保存 usage/finalFields，以单一原子合并规则替换 usageFinal。`Session.usage(request_id=None, investigation_ref=None)` 与 HTTP `/usage` 从完整已提交 session root 投影，不保存累计账本；模型与用途来自冻结请求，摘要沿 summaryFor 归属。

## Impact

完整五字段、Metric/cache 输出、精度溢出和错误状态直接遵循根合同。仅增加一个 session 统计入口，不引入全局 report、费用、模型协议或恢复开关。默认和 MCP 均按需装配，保持 `0.1.0`，原格式卷不推断 finalFields。证据见 [validation](../../../../docs/validation.md)。
