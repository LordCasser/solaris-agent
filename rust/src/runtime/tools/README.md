# `runtime/tools/` — 纯工具基础设施与注册表（L4 叶子层）

本目录位于 L4 执行内核最底层（父模块 [../tools.rs](../tools.rs)，crate 私有），零依赖任何其他 `runtime/*` 兄弟模块（仅依赖 L0–L3），集中承接全部内置系统工具 Schema 目录、4 段工具装配、参数/证据/多模态图像落盘、JSON Schema 校验、`submit_turn_output` 以及 `#[cfg(feature = "mcp")]` 隔离的 stdio MCP 运行时。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../tools.rs](../tools.rs) | 父模块声明 |
| [builtin_catalog.rs](builtin_catalog.rs) | 全部内置系统工具 Schema 构造器与常量（`read_artifact`、`recall_context`、`search_tools`、`search_skills`、`load_skill`、`ask_user`、`background_task`、`task_board`、`conversation_{spawn, observe, ask, send, cancel}` 及 `project_scheduling_schema`） |
| [registry.rs](registry.rs) | `evaluate_conversation_tools`：汇总内置能力工具与 L3 [surface/tool_pool.rs](../../surface/tool_pool.rs) 三层覆盖求值，生成 4 段出站 `tools` 数组、6 态 `SessionToolEntry`、`AnnouncedToolPool` 与 `toolFingerprints` |
| [arguments.rs](arguments.rs) | 工具原始参数 1 MiB 边界校验、大 `prepared` 参数内容寻址落盘与恢复期引用还原 |
| [evidence.rs](evidence.rs) | 工具执行证据内容寻址落盘（`<sha256>.json`）、读取与 `read_artifact` 字符切片读取 |
| [projection.rs](projection.rs) | 工具结果面向模型投影（`to_model` / `to_model_parts` / 截断提示） |
| [image_artifact.rs](image_artifact.rs) | 多模态图像魔数校验（PNG/JPEG/WebP/GIF）、20 MiB 上限、`> 8 KiB` 原子落盘 `<sha256>.bin` 及模型视觉模态判定 |
| [schema.rs](schema.rs) | 工具 JSON Schema 参数递归校验器 `argument_violation` |
| [records.rs](records.rs) | `call:<ref>` 持久化变更构造、规范错误文本 `error_content` 与调度终态序号计算 |
| [submit_turn_output.rs](submit_turn_output.rs) | `CompletionPolicy::Strict` 下 Lane 5 独占 `submit_turn_output` 工具定义、Schema 与自定义 `validate` 回调求值 |
| [mcp.rs](mcp.rs) | 重导出 L1 `definitions::mcp_tool` 契约类型并在 `#[cfg(feature = "mcp")]` 下编译基于 `rmcp` 的 stdio 客户端（`connect_stdio_mcp`、RAII `InflightGuard` 与有界 250 ms 关闭排空） |
