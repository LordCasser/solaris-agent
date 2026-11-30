# `solaris-agent` — Rust 原生云端 Agent SDK

`rust/` 是 Solaris Agent 云端运行时 SDK 的 Rust 原生实现（Edition 2024，MSRV `1.89`），完整交付 **Layers 1–5 + v0.5.0 + v0.6.0** 统一正交架构：单 Session 多 Conversation 树（含四回调一致的 `Conversation.metadata` 透传与两阶段短锁 `resolve_spawn_metadata` 钩子）、内置三模型流式协议（`chat-completions` / `openai-responses` / `anthropic-messages`）与公开 `DefaultProtocol` 装饰器基元、多模态图片内容寻址落盘、5 泳道异步工具调度与四控制动词 `Directive`（含 `settlePolicy` 预设热切换）、通用 `CompletionGate` 宿主结算策略（`on_before_settle` / `settle_presets` / `TurnSettleContext::probe` / `Paused(host_pause)`）、可选每对话结构化任务板 `TaskBoard`（KV 缓存零穿透且兼容 Anthropic Extended Thinking）、存储层单分支重写会话分叉 `fork_session`、宿主非人类异步事件投递 `post_event`、共享 KV 前缀只读旁路 `sideband()`/`probe()`、选择性上下文压缩与零 LLM `recall_context`、有界实时观察流 `WatchStream` 以及持久化人机交互 `ask_user`/`tool_approval` 与崩溃恢复。

根合同规格见 [../openspec/specs/](../openspec/specs/)，跨语言进展见 [../docs/implementation-matrix.md](../docs/implementation-matrix.md)。

## 公开 API 分组（`solaris_agent::*`）

| 能力分组 | 核心公开导出 | 职责边界 |
|---|---|---|
| 声明与装配 | `define_profile`、`define_tool`、`define_mcp_tools`、`ProfileOptions`、`ToolOptions`、`ContentPart`、`ToolToModelPartsFn`、`CompletionPolicy`、`TurnSettleContext`、`SettleCandidate`、`SettleDecision`、`SettlePolicyFn`、`SettleProbeOptions`、`SettleProbeResult`、`TaskBoardConfig`、`TaskBoardVisibility`、`ToolSchedulingOptions`、`BackgroundOptions`、`DelegationOptions`、`ContextOptions`、`CompactionOptions`、`HumanInteractionOptions`、`ApprovalPolicy`、`ApprovalDecision`、`ApprovalEvaluationContext`、`TurnValidationContext` | 声明统一 Profile（含通用 `on_before_settle`/`settle_presets` 与可选 `task_board`）、工具（含四回调 `conversation_metadata` 一致透传）及可选 MCP 源，构建期冻结校验 |
| 服务与会话 | `create_agent_server`、`AgentServer`、`AgentServerOptions`、`ResolveSpawnMetadataContext`、`ResolveSpawnMetadataFn`、`CreateSessionOptions`、`ForkSessionOptions`、`Session`、`DirectiveOptions`、`PostEventOptions`、`CompactOptions`、`WatchStream` | 数据卷 `CLOEXEC` 排他锁、`implementationHash` 漂移检测、会话创建/打开/分叉（`fork_session`）/删除、`submit`/`submit_parts`/`post_event`/`directive`/`resume`/`rewind`/`compact`/`task_board`/`activity`/`watch` |
| 多对话与旁路 | `ConversationRegistry`、`ConversationHandle`、`CreateConversationOptions`、`SidebandOptions`、`SidebandCommit`、`SidebandCompleteFn` | 对话树管理、`metadata` 隔离透传与 `initial_tasks` 播种、`birthTools` 冻结、重挂载、共享 KV 前缀 `sideband()`/`probe()` 与四重 CAS 原子提交 |
| 人机交互 | `InteractionChannel`、`InteractionSubscription`、`InteractionCallbackFn` | 持久化 `ask_user` 与 `tool_approval` 待决队列、可重放事件订阅、`resolve()` 幂等与 409 冲突保护 |
| 协议、错误与基础工具 | `Protocol`、`DefaultProtocol`、`ModelStream`、`Error`、`Result`、`Clock`、`Timer`、`use_clock`、`util::base64`、`McpConnection`（`mcp` feature） | 内置三协议流解码、可包装 `DefaultProtocol` 与可注入 `Protocol` 替身、可控时钟、零依赖 RFC 4648 Base64 编解码及稳定错误码 |

## 模块目录导航

- [src/](src/README.md)：核心源码树，包含 [core/](src/core/README.md)、[definitions/](src/definitions/README.md)、[llm/](src/llm/README.md)、[records/](src/records/README.md)、[server/](src/server/README.md)、[session/](src/session/README.md)、[storage/](src/storage/README.md)、[util/](src/util/README.md)
- [tests/](tests/README.md)：Layers 1–5 + v0.5.0 + v0.6.0 集成测试、对抗回归与真实 OS `SIGKILL` 崩溃恢复测试
- [examples/](examples/README.md)：不随 crate 分发的最小 HTTP/SSE 参考交付层
- [scripts/](scripts/README.md)：源码外 `.crate` 打包与独立消费者验证脚本

## 并发、锁与资源约束

1. **短锁状态转换 + 锁外异步 I/O**：`SessionState` 由同步 `std::sync::Mutex` 保护，`Journal` 追加仅在同步临界区内完成；`> 8 KiB` 多模态图片附件落盘、模型流、工具执行、旁路采样与 HITL 等待均在锁外执行，编译期杜绝跨 `.await` 持锁。
2. **可选依赖按需编译**：默认构建不编译 MCP 客户端；开启 `--features mcp` 时才启用 `rmcp` 与 `connect_stdio_mcp`。
3. **纯计费提交分离**：`probe()`、失败/取消的旁路及普通请求计费走 `commit_accounting_changes`（仅追加 `request:*`/`attempt:*`），不推进 `timeline:current.head`。

## 本地验证命令

```sh
cd rust
cargo test --locked --all-targets
cargo test --locked --all-targets --all-features
python3 scripts/check-package.py
```

验证完成后请按仓库规范清理本地构建目录：`cargo clean`（保留 `Cargo.lock`，不清理全局 Cargo 缓存）。
