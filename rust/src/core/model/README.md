# `core/model/` — 模型选择、载荷构造、采样与技能目录

本目录封装模型目录解析、上下文与水位预算、KV 一致请求载荷构造、带流空闲超时的单次采样、延迟调度结果投影以及按需/可发现技能目录。对应模块入口为 [../model.rs](../model.rs)。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [selection.rs](selection.rs) | 解析 `providerId/modelId`、校验 Profile 允许列表与独立 `compactionModel`、计算 `ContextBudget`（含软/硬压缩水位） |
| [request.rs](request.rs) | 构造规范化线缆载荷 `build_wire_payload`（仅在工具集非空时附加 `toolChoice`、按需附加 `reasoningEffort`/`responseFormat`）及冻结 `request:<ref>` 记录 |
| [attempt.rs](attempt.rs) | 执行单次流式模型采样 `run_model_attempt`，聚合文本/推理/工具调用并强制流空闲超时与 Delta 回调转发 |
| [schedule_projection.rs](schedule_projection.rs) | 在异步调度开启时按 `terminalOrder` 收集未送达的迟到终态工具调用，并将其持久化投影为合成配对消息（`tool_scheduling_results`） |
| [skill_catalog.rs](skill_catalog.rs) | 加载本地 `SKILL.md` / `.md` 技能文件、按 Token 预算渲染 `discoverableSkills` 目录摘要并支持关键词检索 |
