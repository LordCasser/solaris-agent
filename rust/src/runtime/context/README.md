# `runtime/context/` — 纯上下文投影与请求组装层（L4）

本目录位于 L4 执行内核（父模块 [../context.rs](../context.rs)，crate 私有），严格位于 [../sideband.rs](../sideband.rs) 之下：仅执行纯无状态上下文投影、逻辑单元切分、压缩计划规划、模型选择、异步调度投影以及冻结请求与 Layer 7 通知组装（依赖 `run_sideband` 的单飞压缩器与召回执行位于 [../execution/](../execution/README.md)）。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../context.rs](../context.rs) | 父模块声明 |
| [messages.rs](messages.rs) | 系统提示词组装 `assemble_system_prompt`（实时解析 Layer 2 `instructionPreset`/`profile.instructions`、Layer 3 `loadedSkills`/渐进披露摘要与三档同源 Layer 4a 协作提示词：`can_spawn` 完整 `delegation.md` / `!can_spawn && can_manage_children` 管理与通信提示词 / `!can_manage_children && can_comm` 纯通信提示词，低权限档绝不提及无权工具）、逻辑消息投影 `build_model_messages_for_model`（含图片附件水合、无视觉模型降级占位、空文本块兜底回退与跨模型剥离全部推理扩展字段）及跨三协议工具历史折叠 `fold_tool_history_to_text`（折叠带工具调用的助手消息时过滤 `type: "reasoning"` 避免 `sideband(tools_mode = Disabled)` 回传孤立推理项） |
| [units.rs](units.rs) | 逻辑消息单元切分 `build_logical_units`、有效消息投影 `project_effective_messages`、单元物理范围解析及分支回退压缩视图裁剪 `trim_compaction_view_to_messages` |
| [compaction_plan.rs](compaction_plan.rs) | 选择性压缩指令格式化、压缩计划 Schema 与校验物化 `validate_and_materialize_compaction_plan` |
| [request.rs](request.rs) | 冻结请求记录 `build_request_record`、线载荷构造 `build_wire_payload` 及 Layer 7 尾部瞬态通知（`<task_board>` + `<tool_changes>`）构建与追加 |
| [selection.rs](selection.rs) | Profile 白名单与推理力度校验 `validate_model_for_profile`、上下文窗口与软/硬压缩水位 `resolve_context_budget` 及活跃模型/画像感知工具输出限幅 `resolve_conversation_tool_output_limit`（模型目录查找复用 `definitions::provider::lookup_catalog_model`） |
| [schedule_projection.rs](schedule_projection.rs) | 异步调度迟到结果投影 `build_scheduling_delivery_messages`、`collect_undelivered_late_settled` 与边界物化 `materialize_late_scheduling_results`（读兼容旧 `schedule.content` 并对非 `running` 回退 `receiptContent`，共享 `select_bounded_late_settled` 按整行 `<= 768 KiB` 物理预算［含双层转义、`parts` 复本与已选 `call_updates`］安全分页且保单条前进，并保留迟到工具 `receiptParts` 图片片段） |
