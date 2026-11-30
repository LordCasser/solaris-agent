# `core/tool/` — 工具注册、5 泳道调度器、证据外置与 HITL 门控

本目录承载 Layers 1–5 与 v0.8.0 的全部工具运行时机制：中性 `ToolPool` 边界代数、三层配置覆盖栈与 6 态只读枚举、4 段确定性出站工具序与基于 `Journal` 物理 `commit_seq` 的延迟工具准入序、JSON Schema 参数校验与超大参数防护、内容寻址证据外置与 owner-scoped `read_artifact`、5 泳道 Tokio 调度器与自适应合并窗口、后台长任务（含活跃期 `background_task` 保留挂载）、工具级/Profile 级审批门控、`ask_user`、`submit_turn_output` 以及可选 MCP 客户端桥接。对应模块入口为 [../tool.rs](../tool.rs)。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [registry.rs](registry.rs) | 实现纯 `ToolPool` 边界与委派求交函数、单链 `effective_delivery` 优先级、纯 `Journal` 物理 `(commit_seq, change_idx)` 序 `derive_admitted_deferred_order`、统一三层求值 `evaluate_conversation_tools`（6 态 `ToolStatus`、4 段出站序、`discovery: Always` 前缀稳定、`background_task` 活跃保留、`AnnouncedToolPool` 与 `toolFingerprints`）、`filter_session_tool_entries` 及 `compute_tools_changed_event` |
| [schema.rs](schema.rs) | 轻量级 JSON Schema 校验器（类型、必填键、枚举、数组/对象递归校验） |
| [arguments.rs](arguments.rs) | 解析工具 JSON 参数、强制 1 MiB 原始参数字节上界（超限拒绝落盘 JSONL）与预处理参数引用 |
| [evidence.rs](evidence.rs) | 内容寻址工具证据落盘（> 16 KiB 写入会话 `artifacts_dir/<sha256>.json`，`PerSessionDir` 默认为 `<sid>/artifacts/`、`Flat` 为 `<sid>.artifacts/`）与严格限制生产对话或已投递收件箱接收者的 `read_artifact` 切片读取 |
| [image_artifact.rs](image_artifact.rs) | 受检多模态图片校验（PNG/JPEG/WebP/GIF 魔数、像素宽高解析与 `20 MiB` 上限）、`> 8 KiB` 内容寻址会话 `artifacts_dir/<sha256>.bin` 原子落盘/SHA-256 读回校验、视觉瓦片 Token 估值及纯文本模型省略占位生成 |
| [projection.rs](projection.rs) | 有界模型回执投影（`to_model`、`to_model_parts` 多模态图文投影、错误格式化与超长截断续读提示） |
| [records.rs](records.rs) | `call:<callRef>` 记录键与调用记录辅助构造器 |
| [turn_scheduler.rs](turn_scheduler.rs) | 5 泳道 Tokio `TurnScheduler`（`Control`/`Suspend`/`Parallel`/`Serial` + `suspend_for_approval` 立即释放并发槽位并保留取消句柄 + `resume_approved` 队头优先重入 + `cancel_all_live`） |
| [scheduling_turn.rs](scheduling_turn.rs) | 每 Turn 自适应合并等待窗口（`QUIET_WIN=250ms`、`MAX_WIN=750ms`、`ERROR_WIN=100ms`、非 ACK 门控）与 `drain_for_completion_gate` |
| [scheduling_schema.rs](scheduling_schema.rs) | 异步调度内置工具及参数 Schema 定义 |
| [background.rs](background.rs) | `BackgroundTaskManager`：前台超期自动脱壳为后台任务、容量上限、`has_active_for_conversation`（保护工具组移除期间 `background_task` 持续挂载）、`background_task`（`list`/`wait`/`cancel`）与 Turn 结束清理 |
| [approval_gate.rs](approval_gate.rs) | `Tool > Profile > Never` 审批策略优先级求值与拒绝/超时失败闭合回执构造 |
| [ask_user.rs](ask_user.rs) | `ask_user` 参数校验（`question`/`options`/`allowFreeform`）与响应/超时回执格式化 |
| [submit_turn_output.rs](submit_turn_output.rs) | `strict` 完成模式下 `submit_turn_output` 的 Schema 校验与宿主自定义 `validate` 回调求值 |
| [task_board.rs](task_board.rs) | 内置 Lane 1（`Control`）零槽位 `task_board` 工具（`update` / `read`）参数解析与跨对话拓扑可见性授权（`SelfOnly` / `Ancestors` / `Tree`） |
| [mcp.rs](mcp.rs) | 在 `--features mcp` 下基于 `rmcp` 提供 stdio MCP 连接、工具清单发现与代理执行（默认构建不编译） |
