# `runtime/prompts/compaction/`

选择性上下文单元压缩提示词目录（Layer 4）。

## 文件说明

- `selective-plan.md`：驱动 `CompactionPlanSchema` 连续划分 `[u_1 .. u_N]` 的旁路压缩指令（明确禁止将 `<unit_spine>` 行或 `<compacted_context>` XML 标签复制到 `summary` 中）。
