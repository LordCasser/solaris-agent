# `rust/src/` — Crate 根与模块树

本目录是 `solaris-agent` Rust crate 的源码根目录，包含库入口 [lib.rs](lib.rs)、顶层模块入口文件（`server.rs`、`session.rs`、`core.rs`、`records.rs`、`storage.rs`、`definitions.rs`、`llm.rs`、`errors.rs`、`util.rs`）以及对应的子模块目录。

## 架构位置与模块依赖

模块间遵循单向依赖关系：

1. **声明与错误层**：[definitions/](definitions/README.md)（通道、模型、工具与配置声明）与 [errors.rs](errors.rs)（统一结构化错误 `Error`）。
2. **宿主装配与会话边界层**：[server/](server/README.md)（跨会话服务宿主与卷锁生命周期）→ [session/](session/README.md)（单会话状态锁、三态授权、取消、恢复、分叉与查询入口）。
3. **核心执行组合层**：[core/](core/README.md)（组织 [execution/](core/execution/README.md)、[conversation/](core/conversation/README.md)、[context/](core/context/README.md)、[model/](core/model/README.md)、[tool/](core/tool/README.md) 与 [surface/](core/surface/README.md)）。
4. **存储、记录语义与协议层**：[records/](records/README.md)（持久记录结构与重放校验）、[storage/](storage/README.md)（JSONL `Journal`、响应去重与 `VolumeLock`）、[llm/](llm/README.md)（Chat Completions 协议适配）。
5. **共享基础函数层**：[util/](util/README.md)（JSON 深拷贝、UUID、可注入时钟 `Clock`）。

## 顶层文件与子模块说明

| 文件或子目录 | 功能说明 |
|---|---|
| [lib.rs](lib.rs) | crate 根入口：声明顶层模块并重导出公开 API（`AgentServer`、`Session`、`Submission`、`Submitter`、`WorkflowContext`、通道与工具声明工厂、查询参数类型、`Protocol`、`Clock` 与 `Error`） |
| [errors.rs](errors.rs) | 定义统一的 `Error` 结构体（含 `code`、`status`、`retryable`、`retry_after_ms`、可选结构化 `details`）与 `Result<T>` 别名 |
| [definitions.rs](definitions.rs) / [definitions/](definitions/README.md) | 四类通道、模型服务商、本机/MCP 工具、委派拓扑与会话配置选项的声明结构及静态校验 |
| [server.rs](server.rs) / [server/](server/README.md) | `AgentServer` 与 `ServerOptions`：装配校验、每通道 `implementationHash` 计算、会话注册表、MCP 工具刷新与按值 `close` |
| [session.rs](session.rs) / [session/](session/README.md) | `Session` 与 `Submission`：输入幂等接纳、会话范围模型绑定解析、三态授权门、停止优先级、显式 `recover`、时间线 `rewind`、显式 `rebind`、有界 `watch` 与只读查询 |
| [core.rs](core.rs) / [core/](core/README.md) | 执行组合层总入口，协调上下文组装、对话与委派、四类通道执行策略、模型请求、工具批次与表面视图投影 |
| [records.rs](records.rs) / [records/](records/README.md) | 持久记录语义解释与重放校验：实现绑定、工具来源快照、权威 `attempt` 选择、闭合步边界、`workflow` 检查点、`loop` 调度与 `timeline` 分支索引 |
| [storage.rs](storage.rs) / [storage/](storage/README.md) | `VolumeLock` 数据卷独占锁、JSONL `Journal` 追加与尾修、响应正文去重编码与 `<stem>.index/` 派生发布索引 |
| [llm.rs](llm.rs) / [llm/](llm/README.md) | `Protocol` trait 与内置 Chat Completions 流式协议、SSE 解码、按所选目录项计算的双字节上限与错误分类 |
| [util.rs](util.rs) / [util/](util/README.md) | JSON 深拷贝、UUID 生成与校验、可注入时钟 `Clock` 与 ISO-8601 时间换算 |
