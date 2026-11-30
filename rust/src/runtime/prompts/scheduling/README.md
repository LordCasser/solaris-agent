# `runtime/prompts/scheduling/` — 异步调度提示词

本目录包含工具并发调度说明模板，由 [../../prompts.rs](../../prompts.rs) 内嵌加载并注入 `{{limit}}` 并发上限。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [base.md](base.md) | 多工具并发调度与串行/挂起泳道行为指南模板 |
