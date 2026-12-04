# `runtime/context/` — 纯上下文投影与请求组装层（L4）

本目录位于 L4 执行内核（父模块 [../context.rs](../context.rs)，crate 私有），严格位于 [../sideband.rs](../sideband.rs) 之下：仅执行纯无状态上下文投影、逻辑单元切分、压缩计划规划、模型选择、异步调度投影以及冻结请求与 Layer 7 通知组装（依赖 `run_sideband` 的单飞压缩器与召回执行位于 [../execution/](../execution/README.md)）。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../context.rs](../context.rs) | 父模块声明 |
| [messages.rs](messages.rs) | 系统提示词组装 `assemble_system_prompt`（实时解析 Layer 2 `instructionPreset`/`profile.instructions`、Layer 3 `loadedSkills`/渐进披露摘要与同源 Layer 4a 协作提示词：`can_spawn` / `can_manage_children` / `can_comm` 与受控 `can_configure`，说明 `conversation_delegate` 与 `conversation_send` 的正交区别及原生运行事件）、逻辑消息投影 `build_model_messages_for_model`（含 `role: "event"` 仅透传 `content`+有效 `parts`［零 `meta`］、图片附件水合、无视觉模型降级占位、空文本块兜底回退与按 `(active_model_key, active_model_binding_hash)` 跨模型/换网关剥离推理字段）及跨三协议工具历史折叠 `fold_tool_history_to_text` |
| [units.rs](units.rs) | 逻辑消息单元切分 `build_logical_units`（每条持久化 `role: "event"` 构成独立原子 `"event"` 单元）、有效消息投影 `project_effective_messages`（单条瞬态 `compacted_context_anchor` 原生事件含 `scope: "replaced_history_only"`）、单元物理范围解析及分支回退压缩视图裁剪 `trim_compaction_view_to_messages` |
| [compaction_plan.rs](compaction_plan.rs) | 选择性压缩指令格式化（含 `event` 单元支持）、严格符合 OpenAI `strict: true` 子集的 `compaction_plan_schema()`（根与 span 均 `additionalProperties: false` 且全字段 `required`，`summary: ["string", "null"]`、`preservedRefs: anyOf([array, null])`）与校验物化 `validate_and_materialize_compaction_plan` / `validate_and_materialize_compaction_plan_for_prefix`（支持最长适配前缀 `[u_1..u_k]`、`coveredThroughSeq = u_k.endSeq` 与保留前缀截断后的既有视图尾项，返回封闭词表失败原因：`invalid-span-action` / `non-contiguous-or-overlapping-span` / `empty-compact-summary` / `no-net-token-reduction`） |
| [request.rs](request.rs) | 冻结请求记录 `build_request_record`（持久化未校准 `estimatedInputTokens` 与 `modelBindingHash`）、线载荷构造 `build_wire_payload`（顶层透传 `activeModelKey` 与 `activeModelBindingHash`）及 Layer 7 尾部单条瞬态原生事件（`task_board_notice` + `tool_changes_notice`）构建与追加 |
| [selection.rs](selection.rs) | Profile 白名单与推理力度校验 `validate_model_for_profile`（`400 model-not-allowed` 附 `allowedModels`、`400 effort-not-allowed` 附 `supportedEfforts` 含 `[]`）、唯一真相 `resolve_effective_effort`（严格仅读取 `activeBinding.effort`）、统一出生绑定解析 `resolve_initial_binding` / `entry_supported_efforts` / `effective_binding_values`、上下文窗口与软/硬压缩水位 `resolve_context_budget` 及结合 `resolve_binding_with_fallback` 的活跃模型/画像感知工具输出限幅 `resolve_conversation_tool_output_limit` |
| [schedule_projection.rs](schedule_projection.rs) | 异步调度迟到结果投影 `build_scheduling_delivery_messages`、`collect_undelivered_late_settled` 与边界物化 `materialize_late_scheduling_results`（产出单条原生 `role: "event"` `tool_scheduling_results` 消息并保留 `parts` 含图片片段；共享 `select_bounded_late_settled` 按整行 `<= 768 KiB` 物理预算安全分页且保单条前进） |
