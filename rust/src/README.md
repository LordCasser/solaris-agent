# `src/` — Solaris Agent Rust 核心源码树

本目录承载 `solaris-agent` crate 的全部运行时实现，通过 [lib.rs](lib.rs) 统一导出公开 API，内部记录编码与存储细节保持在模块边界内。

## 模块与文件说明

| 模块 / 文件 | 职责说明 |
|---|---|
| [lib.rs](lib.rs) | Crate 根公开导出面：声明模块并 re-export 声明工厂、服务/会话句柄、多对话/旁路、HITL、协议与错误类型 |
| [errors.rs](errors.rs) | 统一 `Error`（稳定 `code`、HTTP 中性 `status`、`retryable`、`retry_after_ms`、可选结构化 `details`）与 `Result<T>` |
| [definitions.rs](definitions.rs) / [definitions/](definitions/README.md) | 统一 `ProfileDefinition`（含通用 `on_before_settle`/`settle_presets` 与可选 `TaskBoardConfig`）、`ToolDefinition`、Provider 目录与 `McpToolSource` 声明及校验 |
| [records.rs](records.rs) / [records/](records/README.md) | 持久化 JSONL 记录构造器与校验器（绑定、对话、交互、合成配对、结构化任务板 `task_board`、时间线分支/节点/索引、请求/尝试） |
| [storage.rs](storage.rs) / [storage/](storage/README.md) | 声明式存储布局 `StorageOptions`/`layout`、追加式 JSONL 日志 `Journal`（含只读快照模式）、卷/会话双粒度排他锁 `VolumeLock`、内容寻址大响应与显式身份按需索引 |
| [llm.rs](llm.rs) / [llm/](llm/README.md) | `Protocol` trait、公开 `DefaultProtocol` 三协议路由器（Chat Completions / OpenAI Responses / Anthropic Messages SSE）与传输诊断 |
| [core.rs](core.rs) / [core/](core/README.md) | 执行引擎核心：上下文与选择性压缩、多对话委派、Turn 驱动（含通用 `CompletionGate` 与 `TaskBoard`）、模型选择、提示词资产、召回、旁路、投影与 5 泳道工具调度 |
| [session.rs](session.rs) / [session/](session/README.md) | `Session` 生命周期、时间线提交与多分支回退、`Directive` 归一化与幂等、两阶段短锁 `spawn_child`、`ConversationRegistry`、`InteractionChannel` 与 `WatchStream` |
| [server.rs](server.rs) / [server/](server/README.md) | `AgentServer` 数据卷装配、`implementationHash` 计算与会话创建/打开/分叉（`fork_session`）/列举/删除 |
| [util.rs](util.rs) / [util/](util/README.md) | 引用 ID 生成、JSON 深拷贝与可注入测试时钟 `Clock`/`Timer` |
