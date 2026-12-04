# `runtime/prompts/compaction/` — 选择性压缩提示词

本目录包含 Layer 4 选择性上下文压缩计划生成指令，由 [../../prompts.rs](../../prompts.rs) 内嵌加载。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [selective-plan.md](selective-plan.md) | 指导旁路压缩模型按逻辑单元输出符合 OpenAI `strict: true` Schema（全必填键，对 `keep` span 返回 `summary: null` 与 `preservedRefs: null`）的结构化保留/折叠计划的提示词 |
