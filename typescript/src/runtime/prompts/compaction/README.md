# `runtime/prompts/compaction/` — Layer 4 选择性跨度压缩提示词

本叶子目录存放由 [compactionPlan.ts](../../context/compactionPlan.ts) 加载的默认选择性跨度压缩导向提示词资产（可被 `Profile.context.compaction.prompt` 覆盖）。

## 文件说明

| 文件 | 用途 |
|---|---|
| [selective-plan.md](selective-plan.md) | 指导压缩 `sideband` 基于不可分割的闭合单元列表 `[u_1..u_N]` 输出符合 OpenAI `strict: true` Schema（全部 5 字段显式提供，`keep` 时 `summary`/`preservedRefs` 可为 `null`）的严格连续完整 `keep` / `compact` 分区 JSON 计划，保留关键引用并显式禁止将 `<unit_spine>` 行或 `<compacted_context>` XML 标签抄入 `summary` |
