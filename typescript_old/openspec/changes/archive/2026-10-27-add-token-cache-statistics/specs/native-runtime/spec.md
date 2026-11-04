## ADDED Requirements

### Requirement: Promise usage 快照与派生事实索引

TypeScript SHALL 使用逐字段 finalFields 和单一合并函数验证累计观测。Journal SHALL 由原提交写集派生共享的只读事实索引，随原 State 在完整写入后发布，冷重放由原 JSONL 重建；不得逐历史 head 重扫完整记录、持久累计账本或在 rewind 时丢弃真实调用。Session.usage SHALL 在 await 授权前捕获相同索引与 commitSeq，仅校验基础 session 读取及归属，不加载证据附件或恢复业务。

共同合同见[根 change](../../../../../../../openspec/changes/archive/2026-10-27-add-token-cache-statistics/proposal.md)。

#### Scenario: 授权等待期间提交计量或切换分支
- **WHEN** 读取固定快照后另一次提交更新 attempt 或 rewind
- **THEN** 旧响应仍标记原 commitSeq 并只统计其原事实，后续查询读取新边界
