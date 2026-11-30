# `core/` — Agent 运行时执行内核

本目录聚合 Layers 1–5 的核心执行子系统，与 `session/`（状态持久化与并发协调）及 `llm/`（底层 HTTP/SSE 传输）解耦。对应模块入口为 [../core.rs](../core.rs)。

## 子模块说明

| 子模块 / 入口 | 职责说明 |
|---|---|
| [prompts.rs](prompts.rs) / [prompts/](prompts/README.md) | 8 份编译期内嵌提示词资产及分段加载器（含可选 `task-board.md`） |
| [context.rs](context.rs) / [context/](context/README.md) | 系统消息拼装（按需挂载 `task_board` 指南）、逻辑单元切分（`u_<N>`/`c_<N>`）与 Layer 4 选择性压缩计划校验 |
| [model.rs](model.rs) / [model/](model/README.md) | 模型目录解析、上下文预算、KV 一致载荷构建、流式采样执行、延迟调度投影与技能目录 |
| [tool.rs](tool.rs) / [tool/](tool/README.md) | 工具注册与动态可见性、参数校验、内容寻址证据、5 泳道 `TurnScheduler`、自适应合并、`BackgroundTask`、`ApprovalGate`、`ask_user`、`submit_turn_output`、`task_board` 与可选 MCP |
| [sideband.rs](sideband.rs) / [sideband/](sideband/README.md) | Layer 3 共享 KV 前缀只读旁路 `sideband()`/`probe()` 与四重 CAS `SidebandCommit` |
| [conversation.rs](conversation.rs) / [conversation/](conversation/README.md) | 对话收件箱与多对话委派协作（`spawn`/`observe`/`ask`/`send`/`cancel` 及死锁图检测） |
| [recall.rs](recall.rs) / [recall/](recall/README.md) | Layer 4 零 LLM 原文区间召回 `recall_context` |
| [execution.rs](execution.rs) / [execution/](execution/README.md) | `ConversationTurnDriver` 状态机、三层配额守卫与前/后台压缩协调器 |
| [surface.rs](surface.rs) / [surface/](surface/README.md) | 只读外部投影视图（会话、对话上下文/活动/末次响应、工具事实/证据与 Token 用量统计） |
