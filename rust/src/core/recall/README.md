# `core/recall/` — 零 LLM 原文上下文召回（Layer 4）

本目录实现 `recall_context` 内置工具的核心执行逻辑：依据当前对话的 `CompactionView` 与逻辑单元物理映射，直接从不可变日志中按 `[startUnitId, endUnitId]` 闭区间提取原始消息，不发起额外 LLM 合成请求，并严格拒绝反向区间或越界单元引用。对应模块入口为 [../recall.rs](../recall.rs)。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [recall.rs](recall.rs) | 提供 `parse_recall_arguments` 参数校验与 `run_recall_context` 原文区间提取，返回 `{mode: "verbatim", synthesized: false, ...}` 结构化结果 |
