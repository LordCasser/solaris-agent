# `runtime/tools/` — 纯工具基础设施与注册表（L4 叶子层）

本目录位于 L4 执行内核最底层（父模块 [../tools.rs](../tools.rs)，crate 私有），零依赖任何其他 `runtime/*` 兄弟模块（仅依赖 L0–L3），集中承接全部内置系统工具 Schema 目录、4 段工具装配、参数/证据/多模态图像落盘、JSON Schema 校验、`submit_turn_output` 以及 `#[cfg(feature = "mcp")]` 隔离的 stdio MCP 运行时。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../tools.rs](../tools.rs) | 父模块声明 |
| [builtin_catalog.rs](builtin_catalog.rs) | 全部内置系统工具 Schema 构造器与常量（`read_artifact({ artifactRef, offset?, limit? })`［声明动态上下文感知页上限］、`recall_context`、`search_tools`、`search_skills({ query, prefix?, limit? })`、`load_skill({ id })`、`ask_user`、`background_task`、`task_board`、`conversation_{spawn(可选 prompt，移除 initialMessage/instructions，含可选 skills 与三态 effort，additionalProperties: false), configure(model/effort), cancel, terminate, observe, ask, delegate(targetId, prompt, artifactRefs?), send(targetId, content, autoWake?, artifactRefs?，移除 wakeMode)}`）。`search_tools` 公开互斥的 `query` 和 `names` 参数 |
| [registry.rs](registry.rs) | `evaluate_conversation_tools`：直调 `Journal::derive_admitted_deferred_order` 按物理提交序解析已准入延迟工具（保持 L3 `surface/` 零 `storage` 依赖），汇总内置能力工具（含同源 `read_artifact` 挂载谓词［扫描 `inbox:* ∪ delegation:*`］、非静默两阶段 `search_skills`/`load_skill` 挂载，以及单调粘性协作挂载：`can_spawn` 挂 `conversation_spawn`、受控 `can_configure` 挂 `conversation_configure`、`can_manage_children` 按 Segment 2 固定序挂 `conversation_{cancel,terminate}`、`can_comm` 挂 `conversation_{observe,ask,delegate,send}`）与 L3 [surface/tool_pool.rs](../../surface/tool_pool.rs) 三层覆盖求值，生成 4 段出站 `tools` 数组、6 态 `SessionToolEntry`、`AnnouncedToolPool` 与 `toolFingerprints` |
| [arguments.rs](arguments.rs) | 工具原始参数 1 MiB 边界校验、按 `{"raw": raw}` 序列化字节外置（防 `\u0000` 膨胀）与大 `prepared` 参数内容寻址落盘/还原（复用 L1 `records::summary::{INLINE_ARGUMENT_BYTES, parse_offload_stub}`）、`serialized_inner_json_bytes` 精确序列化测量，以及面向历史消息的 `select_message_tool_arguments` / `summarize_tool_arguments` / `minimal_argument_summary`（256 KiB 单调用 / 384 KiB 同批原文保留、Tier-1 `<= 8,192` 键序确定规范摘要与 Tier-2 最小骨架兜底） |
| [evidence.rs](evidence.rs) | 工具执行证据内容寻址落盘（`<sha256>.json`）、统一 `address_display`（`p1.<sha256>` 原始 UTF-8 落盘）、跨对话附件交接判据 `has_transferred_artifacts` 与原生产者解析 `resolve_session_artifact_producer`（统一扫描 `inbox:* ∪ delegation:*`）、二分编码器 `encode_artifact_page`（按 `serialized_inner_json_bytes <= max_json_bytes` 动态硬限页大小）、字面 `p1.` `read_artifact_slice`（支持动态 `limit` 与 `max_limit`，独立回退 `65_536`），以及供观测层共享的非符号链接 + Unix `(dev, ino)` + 整文件 SHA-256 验签读原语 `read_verified_artifact_file`/`read_cas_artifact_bytes_verified` |
| [projection.rs](projection.rs) | 工具结果与技能溢出面向模型动态投影（按 `effective_limit` 与 `serialized_inner_json_bytes` 门控、`to_model_parts` 附带图片持久化时将文本预算减半 `(effective_limit / 2).max(1_024)`、`p1.` 二分截断预览携带 `"limit": effective_limit`，以及 `format_skill_overflow_receipt` 动态预算含 `min_preview_budget = 512.min(effective_limit / 4)` 资源截断预览） |
| [image_artifact.rs](image_artifact.rs) | 多模态图像魔数校验（PNG/JPEG/WebP/GIF）、20 MiB 上限、`> 8 KiB` 原子落盘 `<sha256>.bin`、模型视觉模态判定，并从 L2 `llm::estimate::DEFAULT_VISION_FALLBACK_TOKENS` 引用视觉回退预算常量 |
| [schema.rs](schema.rs) | 工具 JSON Schema 参数递归校验器 `argument_violation` |
| [records.rs](records.rs) | `call:<ref>` 持久化变更构造、内置系统工具与持久化重放安全判定原语（`is_builtin_system_tool_name`/`resolve_call_replay`/`is_persisted_call_replay_safe`，严格仅读持久化 `call.replay`，遗留记录除内置系统工具外一律保守判非安全）、经 UTF-8 二分硬限 `<= ERROR_CONTENT_MAX_BYTES`（`8_192` 序列化内字节）的规范错误文本 `error_content` / `bounded_error_receipt_and_record`（快慢双路径恒保 `code <= 256` 序列化 UTF-8 字节，先二分截断 `message` 再退化 `details`）与调度终态序号计算 |
| [submit_turn_output.rs](submit_turn_output.rs) | `CompletionPolicy::Strict` 下 Lane 5 独占 `submit_turn_output` 工具定义、Schema 与自定义 `validate` 回调求值 |
| [mcp.rs](mcp.rs) | 重导出 L1 `definitions::mcp_tool` 契约类型并在 `#[cfg(feature = "mcp")]` 下编译基于 `rmcp` 的 stdio 客户端（`connect_stdio_mcp`、RAII `InflightGuard` 与有界 250 ms 关闭排空） |
