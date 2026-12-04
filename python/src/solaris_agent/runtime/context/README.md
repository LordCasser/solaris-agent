# `runtime/context/` 模块

位于 L4 中间子层（Layer 4 纯函数上下文与工具装配），聚合叶子层（`prompts/`、`tools/`、`scheduler/`、`taskboard.py`、`interaction.py`）与 L3 `surface/`，构建四段稳定工具表、协议中性出站消息、闭合上下文单元、选择性压缩计划、冻结请求、模型选择及异步调度结果投影；所有函数均为纯同步变换，不持有 `asyncio` 任务且不依赖 `sideband.py` 或 `execution/`。

## 文件说明

- `__init__.py`：聚合导出四段工具装配、消息构建、历史工具折叠、单元切分、压缩计划、冻结请求、模型选择与调度投影辅助函数。
- `tool_assembly.py`：全部运行时内置系统工具构造器（`read_artifact`、`recall_context`、`search_tools`、`search_skills`、`load_skill` 以及 Segment 2 固定顺序的 8 个协作工具：`conversation_spawn`［可选非空白 `prompt`，移除 `initialMessage`/`instructions`］ -> `conversation_configure` -> `conversation_cancel` -> `conversation_close` -> `conversation_observe` -> `conversation_ask` -> `conversation_delegate` -> `conversation_send`［移除 `wakeMode`］）与四段固定顺序工具装配入口 `assemble_conversation_tools`（`read_artifact` 挂载谓词扫描 `inbox:* ∪ delegation:*`）。
- `messages.py`：分层系统提示词装配（`assemble_system_prompt`，Layer 4a 提示词与 fallback 同步纳入 `conversation_delegate`）、工具回执与原生运行事件协议投影（`provider_tool_receipt_messages`，经共享 `merge_event_text` 统一 `role: "event"` 在 `supports_image=True/False` 下的正文与图片/占位投影，绝不因切换能力丢弃 `content` 或文本 `parts`）、持久化消息（含 `role: "event"` 与 `stagedEvents` 瞬态投影）与 `CompactionView` 出站投影（`build_model_messages`）以及 `tools_mode="disabled"` 历史工具折叠（`fold_tool_history_to_text`，保留 `role: "event"` 透传）。
- `units.py`：闭合上下文单元（`u_<N>` 原子单元［每条持久化 `role: "event"` 构成独立原子 `event` 单元］ / `c_<N>` 单条瞬态 `compacted_context_anchor` 摘要锚点双命名空间）划分、有效历史投影、物理范围解析与分支 `rewind` 视图裁切。
- `compaction_plan.py`：OpenAI `strict: true` 子集 `COMPACTION_PLAN_SCHEMA`（根/span 均设 `additionalProperties: False` 与全 5 字段 `required`、`summary: ["string", "null"]`、`preservedRefs: anyOf(string[], null)`）、消息 Token 估值（支持 `role: "event"`）、压缩指令构造、前缀裁切辅助 `slice_compaction_view_for_prefix` 与选择性跨度校验物化（`keep`/`compact` 均接受 `preservedRefs: None | []` 并支持前缀 `coveredThroughSeq` 与保留后缀条目）。
- `request.py`：不可变 `FrozenRequest` 装配（`collect_layer7_notices`、`append_layer7_notices` 将 Layer 7 有序 `[task_board_notice, tool_changes_notice]` 以瞬态 `role: "event"` 注入尾部、`build_wire_payload`、`build_request_record`）。
- `selection.py`：模型目录查找、Profile 允许列表校验、统一出生绑定解析（`resolve_initial_binding`）、运行期唯一真相绑定解析、接入 `binding_fallback` 的 `resolve_conversation_context_tokens`、压缩默认输出预算公式、严格 O(1) 零 `pread` 确认输入校准查询（`resolve_input_token_calibration_ratio` 读取 `SecondaryMetaIndex.active_calibration_slot`）与实时窗口预算解析。
- `schedule_projection.py`：将异步/后台晚到调度结果收集并物化为单条原生 `role: "event"`（`tool_scheduling_results`，含多模态 `parts`、`LATE_SCHEDULING_ROW_CAP_BYTES = 768 KiB` 行预算保护与单项前进）。
