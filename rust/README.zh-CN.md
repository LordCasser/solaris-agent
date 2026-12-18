# Solaris Agent for Rust

[English](README.md) | 简体中文

`solaris-agent`（Rust crate，`2.0.0`，Edition 2024，MSRV `1.89`）是 **Solaris Agent** 通用 Agent 运行时底座的 **Rust 原生异步进程内 SDK**。运行时基于 `tokio` 多线程执行器，全部公开 `async fn` 带编译期 `Send` 守卫，`src/llm/` 全目录 `0 unsafe`。

宿主通过 `solaris_agent::*` 根导出装配声明式 `Profile`、模型目录、领域工具与宿主回调，即可在进程内自由组合单次结构化生成、多轮交互助手、自主编码终端、确定性多阶段流水线、多专家蜂群、事件驱动守护或人机协同审批 Agent；crate 不内置 Web 服务器或业务 IAM。整体分层与架构图见 [根 README](../README.zh-CN.md)，逐层用法见 [内核参考手册（v1.0.0）](../docs/manual/README.md)，跨语言共同合同见 [根 OpenSpec](../openspec/README.md)，Rust 原生实现约束见 [rust/openspec/](openspec/README.md)。

---

**延迟工具发现与选择（`tool-conversations@1.3.0`）**。`auto` 模式下模型先看到有界（`<= 6,144` UTF-8 字节、单条描述截断 256 字节）的延迟工具目录或贪心分组计数，`always` 模式保持常量指引。`search_tools` 使用兼容主流 LLM Provider 的平铺对象 Schema：关键词搜索返回全量排序后的候选页与 `totalMatched`，仅 `search_tools({names: [...]})` 或精确完整名/唯一 MCP 短名才写入 `admitted` 并在后续请求挂载所选工具 Schema。`search_skills` 复用相同排序，正文仍由 `load_skill` 加载。详见[工具发现与准入提案](../openspec/changes/archive/2026-12-12-separate-discovery-and-admission/proposal.md)。

## 安装、特性门控与本地验证

```sh
cargo add solaris-agent
# 按需启用 stdio MCP 客户端：
cargo add solaris-agent --features mcp
```

`Cargo.toml` 按需门控 TLS 与 MCP 依赖：

- `default = ["default-tls"]`：转发 `reqwest/default-tls`，直接支持 HTTPS 模型网关；
- `rustls-no-provider`：转发 `reqwest/rustls-no-provider`，支持下游通过 `default-features = false, features = ["rustls-no-provider"]` 自行注入 `CryptoProvider`（如 `ring`）；
- `--no-default-features`：零 TLS 轻量化构建，适用于纯本地 HTTP 或自定义 `Protocol` 场景（不会触发 rustls provider panic）；
- `mcp`：按需启用 stdio MCP 客户端支持（`dep:rmcp`）。

```sh
cd rust
RUSTFLAGS="-D warnings" cargo test --no-default-features
RUSTFLAGS="-D warnings" cargo test --locked --all-targets
RUSTFLAGS="-D warnings" cargo test --all-features
python3 scripts/check-package.py
cargo clean   # 清理本项目 target/，保留 Cargo.lock
```

- `scripts/check-package.py`：在独立 `CARGO_TARGET_DIR` 执行 `cargo package --locked`，校验 `.crate` 白名单与 8 份提示词资产，自动提取并编译 `.crate` 内 `README.md` 与 `README.zh-CN.md` 的快速上手代码块，并在源码外分别以默认特性与 `serde_json/preserve_order` 特性构建独立 consumer crate（含 9 项编译期负向冻结断言）。

---

## 快速上手

```rust
use serde_json::json;
use solaris_agent::{
    AgentServerOptions, CreateSessionOptions, ProfileOptions, ToolOptions, create_agent_server,
    define_profile, define_tool,
};
use std::sync::Arc;
use std::time::Duration;

#[tokio::main]
async fn main() -> solaris_agent::Result<()> {
    let lookup_status = define_tool(ToolOptions::new(
        "lookup_status",
        "查询目标服务健康状态",
        json!({
            "type": "object",
            "properties": { "service": { "type": "string" } },
            "required": ["service"]
        }),
        Arc::new(|args, _ctx| {
            Box::pin(async move { Ok(json!({ "service": args["service"], "healthy": true })) })
        }),
    ))?;

    let mut profile_opts = ProfileOptions::new(
        "ops-assistant",
        "先核实服务状态，再给出简明结论。",
        "openai/gpt-4o",
    );
    profile_opts.models.allowed = Some(vec!["openai/gpt-4o".into()]);
    profile_opts.tools = vec!["lookup_status".into()];
    let profile = define_profile(profile_opts)?;

    let provider = json!({
        "id": "openai",
        "type": "chat-completions",
        "baseUrl": "https://api.openai.com/v1",
        "auth": { "scheme": "bearer", "credentialRef": "OPENAI_API_KEY" },
        "models": [{ "id": "gpt-4o", "contextTokens": 128000, "maxOutputTokens": 16384 }]
    });

    let mut opts = AgentServerOptions::new("./data/solaris", vec![profile], vec![provider]);
    opts.registered_tools = vec![lookup_status];
    opts.resolve_credential = Some(Arc::new(|cred_ref| {
        let key = std::env::var(&cred_ref).unwrap_or_default();
        Box::pin(async move { Ok(key) })
    }));

    let server = create_agent_server(opts)?;
    let session = server
        .create_session(CreateSessionOptions::new("ops-assistant"))
        .await?;

    let main_conv = session.conversations().foreground()?;
    main_conv.submit("检查支付网关当前健康状态", None).await?;
    session.when_idle(Some(Duration::from_secs(30))).await?;

    // close() 仅释放进程内资源句柄，持久会话可随时通过 open_session() 重开
    session.close().await;
    server.close().await;
    Ok(())
}
```

---

## 公开 API 分组（`solaris_agent::*`）

`lib.rs` 仅公开 `definitions`、`errors`、`llm`、`server`、`session`、`util` 六个模块与根重导出；内部层 `records`、`storage`、`surface`、`runtime`、`observation` 均为 crate 私有：

| 能力分组 | 核心公开导出 | 职责边界 |
| --- | --- | --- |
| **声明与技能** | `define_profile`、`define_tool`、`define_mcp_tools`、`parse_skill_markdown`、`parse_skill_dir`、`discover_skills`、`SkillLoader`、`ProfileOptions`、`ProfileLimits`、`ModelRetryOptions`、`REASONING_EFFORTS`、`resolve_single_tool_output_limit`、`resolve_tool_output_limit`、`DelegationOptions`（`max_open_children` / `allow_configure`）、`EffortOverride` / `MaxOutputTokensOverride`（`Unspecified` / `Clear` / `Set`）、`MetadataOverride`、`ConversationConfigurePatch`、`SpawnResolveContext` / `SpawnResolution` / `ResolveSpawnFn`、`CompletionPolicy`、`TaskBoardConfig`、`ToolSchedulingOptions`、`ContextOptions` / `CompactionOptions` / `RecallOptions` 与 5 项 Recall 常量（`DEFAULT_RECALL_*`、`MIN_RECALL_MAX_PAGE_BYTES`、`MAX_RECALL_*`）、`HumanInteractionOptions`、`SESSION_SCHEMA_VERSION`（`8`） | `agentskills.io` 解析发现与进程内实时 `SkillLoader`；声明统一 `Profile`、三态配置补丁（`Unspecified` / `Clear` / `Set`）、有界 `RecallOptions`、本机工具与按需 MCP 源，装配期冻结校验。 |
| **服务与会话** | `create_agent_server`、`AgentServer`（`profiles` / `is_closed` / `model_defaults` / `update_surface` / `create_session` / `open_session` / `fork_session` / `delete_session` / `list_session_summaries` / `inspect_session`）、`AgentServerOptions`（`.watch` / `with_watch`、`.model_error_policy` / `with_model_error_policy`）、`ModelErrorPolicy`、`ModelErrorPolicyFn`、`ModelErrorContext`、`ModelErrorSnapshot`、`ModelErrorDecision`、`DefaultModelErrorDecision`、`ModelErrorPurpose`（`Turn` / `Sideband` / `Probe` / `Compaction`）、`ModelProtocol`、`WatchServerOptions`、`WatchOptions`、`WATCH_EVENT_TYPES`、`DEFAULT_WATCH_QUEUE_*` / `MIN_WATCH_QUEUE_*` / `MAX_CONFIGURED_WATCH_QUEUE_*`、`MAX_PARTIAL_OUTPUT_TEXT_BYTES`、`MAX_PARTIAL_OUTPUT_REASONING_BYTES`、`MAX_PARTIAL_OUTPUT_BLOCKS`、`PartialOutputBlock`、`TurnPartialOutput`、`ModelDefaultsSnapshot`、`BindingFallbackPolicy`、`StorageOptions`、`Session`（`resume` / `resume_all` / `post_to_inbox` / `when_idle` / `update_metadata` / `update_limits` / `set_overrides` / `usage_query` / `branches` / `turns` / `messages_page` / `message_summaries` / `tool_facts*` / `artifact_source` / `read_artifact` / `watch` / `watch_with`）、`SessionInspector`、`PostToInboxOptions`、`CompactOptions`、`WatchStream` | 不可变 `HostSurfaceSnapshot`、O(1) 缓存 `model_defaults()`、升序隔离 `profiles()`、开放式 `binding_fallback`、覆盖 4 类采样用途且带 `catch_unwind` 隔离的运行态同步 `model_error_policy`、Schema v8 统一 `CompactionView` + 投影期 `<unit_spine>` + 纯本地 3 模态确定性 `recall_context`（零 LLM 调用）、有界展示专用已取消轮次 `TurnPartialOutput`（`session-service@2.0.0`）、声明式双粒度排他锁、非阻塞取消安全会话生命周期、无锁只读检视、`usage-statistics@2.0.0`、规范 19 类事件过滤 + 可选无损按对话流因果屏障 `delta` 合并 + 两级有界观察配置及编译期 `Send` 异步控制面。 |
| **多对话与旁路** | `ConversationRegistry`（`terminate` / `configure` / `create` / `reparent`）、`ConversationHandle`（`submit` / `steer` / `steer_message` / `interrupt` / `directive` / `cancel` + `watch` / `watch_with` + `post_to_inbox` + `configure` + `when_idle` + `terminate`，无 `close()`）、`CreateConversationOptions`、`SidebandOptions`、`ProbeOptions`、`SidebandCommit`、`RuntimeEventSpec`、`RUNTIME_EVENT_KINDS`、`PERSISTENT_RUNTIME_EVENT_KINDS`、`TRANSIENT_RUNTIME_EVENT_KINDS`、`is_reserved_tool_name` | 对话树与四动词生命周期、单对话作用域观察 `watch`/`watch_with`、结构化 `configure()` 回执、8 个内置协作工具（`conversation_{spawn, configure, cancel, terminate, observe, ask, delegate, send}`）与解耦 `delegation:<callRef>` 等待、双模式 `sideband`/`probe` 及 `SidebandCommit::record_event`。 |
| **人机交互** | `InteractionChannel`、`InteractionSubscription`、`InteractionCallbackFn` | 持久化非破坏性 `ask_user` / `tool_approval` 待决队列、可重放订阅、`resolve()` 幂等与 409 冲突保护。 |
| **协议、错误与工具** | `Protocol`、`DefaultProtocol`、`ProxyConfig`、`CustomProxyConfig`、`ModelStream`、`Error`、`UpstreamRawError`、`Result`、`Clock`、`Timer`、`use_clock`、`util::base64`、`McpConnection`（`mcp` feature） | 三内置解耦流协议、协议感知 L2 `llm::estimate`、可选 HTTP(S) 代理与可注入 `Protocol` 替身、`0 unsafe` 传输诊断、正交有界内存态 `UpstreamRawError`（`Error::raw`）透传、SSE `provider_protocol_error` 重试归类与可控时钟。 |

---

## 并发、锁与 6 层无环架构约束

- **严格 6 层无环 DAG 与 Crate 私有边界**：全 crate 遵循 `L0 (errors, util) <- L1 (definitions, records) <- L2 (storage, llm) <- L3 (surface) <- L4 (runtime) <- L5 (observation <- session <- server)`，保持 `0` 向上依赖、`0` 顶层或模块内 SCC、`0` `Arc` 循环引用。L2 `llm/` 严守 `projection -> {chat_completions, openai_responses, anthropic_messages} -> estimate` 且全目录 `0 unsafe`；L3 `surface/` 零 `crate::storage` 依赖；校准策略完全归位 L4 `runtime/context/selection.rs`。
- **短锁状态转换与锁外阻塞 I/O**：`SessionState` 由同步 `std::sync::Mutex` 保护，绝不跨 `.await` 持锁；`open_session` / `fork_session` / `delete_session` / `inspect_session` / `list_session_summaries` 与 `SkillLoader` 监听扫描全部卸载到 `tokio::task::spawn_blocking`，并配有取消安全 RAII 守卫（`PendingOpenGuard`、`ForkReaderGuard`、`SidebandInFlightGuard`、`CompactionFinishGuard`）；全局遵守无环锁序 `Session.state -> Session.drivers -> Driver.state`、`Session.state -> wait_graph` 与 `update_mutex -> lifecycle -> 升序 Session.state -> surface.write()`。
- **规范 JSON 与 `serde_json/preserve_order` 免疫**：L0 `util/json.rs` 提供递归按键排序规范序列化，下游启用 `serde_json/preserve_order` 时摘要、指纹与 CAS 附件哈希保持按位一致。
- **托管锁文件与纯内存技能**：卷锁或会话锁（默认 `.lock`）由 `VolumeLock` 托管，宿主切勿直接操作；技能纯内存承载，单会话目录自包含；`inspect_session` 与 `list_session_summaries` 为无锁只读操作。

---

## 模块目录导航

- [src/](src/README.md)：6 层无环核心源码树（L0 [util/](src/util/README.md)、L1 [definitions/](src/definitions/README.md) / [records/](src/records/README.md)、L2 [storage/](src/storage/README.md) / [llm/](src/llm/README.md)、L3 [surface/](src/surface/README.md)、L4 [runtime/](src/runtime/README.md)、L5 [observation/](src/observation/README.md) / [session/](src/session/README.md) / [server/](src/server/README.md)）。
- [openspec/](openspec/README.md)：Rust 原生运行时规格与语言实施约束。
- [tests/](tests/README.md)：Layers 1–5 集成测试、编译期 `Send` 守卫、对抗回归与真实 OS `SIGKILL` 崩溃恢复测试。
- [examples/](examples/README.md)：不随 crate 分发的最小 HTTP/SSE 参考交付层。
- [scripts/](scripts/README.md)：源码外 `.crate` 打包、双模式消费与编译期负向冻结验证脚本。

---

## 版本与许可证

- **当前版本**：`2.0.0`（SemVer 兼容政策见 [根 README](../README.zh-CN.md#版本与兼容性)，完整发布历史见 [CHANGELOG.md](../CHANGELOG.md)）。
- **许可证**：Apache License 2.0，详见 [LICENSE](LICENSE)。
