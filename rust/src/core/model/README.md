# `core/model/` — 模型选择、载荷构造、采样与技能目录

本目录封装模型目录解析、上下文与水位预算、KV 一致请求载荷构造、带流空闲超时的单次采样、延迟调度结果投影以及按需/可发现技能目录。对应模块入口为 [../model.rs](../model.rs)。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [selection.rs](selection.rs) | 解析 `providerId/modelId`、校验 Profile 允许列表与独立 `compactionModel`、计算 `ContextBudget`（含软/硬压缩水位） |
| [request.rs](request.rs) | 构造规范化线缆载荷 `build_wire_payload`（仅在工具集非空时附加 `toolChoice`、按需附加 `reasoningEffort`/`responseFormat`）、冻结 `request:<ref>` 记录，以及统一 Layer 7 尾部合成通知（`Layer7Notice`、`find_last_committed_turn_announced_pool`、`compute_tool_changes_notice`［整组与存活组内差异、XML 转义、`<= 2048` UTF-8 字节边界截断、`search_tools` 尾行门控］、`build_layer7_notices` 与 `append_layer7_notices`） |
| [attempt.rs](attempt.rs) | 执行单次流式模型采样 `run_model_attempt`，聚合文本/推理/工具调用并强制流空闲超时与 Delta 回调转发 |
| [schedule_projection.rs](schedule_projection.rs) | 在异步调度开启时按 `terminalOrder` 收集未送达的迟到终态工具调用，并将其持久化投影为合成配对消息（`tool_scheduling_results`） |
| [skill_catalog.rs](skill_catalog.rs) | 严格模式磁盘技能快照采集 `collect_skill_snapshot_strict`（兼容 `<dir>/<id>/SKILL.md` 与 `<dir>/<id>.md`，拒绝符号链接与路径越界）、两阶段 `.skills-<ref>.tmp + fsync + rename` 原子持久化 `LoadedSkillSnapshot`（冷打开/恢复零磁盘目录访问），并基于内存快照渲染目录摘要与检索正文 |
