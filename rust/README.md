# `solaris-agent` — Rust 原生通用 Agent 运行时 SDK

`solaris-agent`（Rust crate，**`1.0.0`**，Edition 2024，MSRV **`1.89`**）是 Solaris Agent 通用 Agent 运行时底座的 **Rust 原生异步进程内 SDK**（基于 `tokio` 多线程运行时，全部公开 `async fn` 具备编译期 `Send` 守卫，`src/llm/` 全目录 `0 unsafe`）。

作为通用 Agent 底座，本 crate 不固化业务通道、不内置业务 IAM 鉴权或 Web 服务器；宿主只需通过 `solaris_agent::*` 根导出装配声明式 `Profile`、模型目录、领域工具与宿主回调，即可构建单次结构化生成、多轮交互助手、自主编码终端、确定性多阶段工作流、多专家委派蜂群、事件驱动守护或人机协同审批 Agent。完整理念与双视角分层架构见 [根 README](../README.md)，逐层权威用法见 [Kernel Reference Manual（v1.0.0）](../docs/manual/README.md)，跨语言共同合同见根 [OpenSpec](../openspec/README.md)，Rust 原生实现约束见 [rust/openspec/](openspec/README.md)。

---

## 特性门控与快速验证

`Cargo.toml` 采用可组合特性设计，按需引入 TLS 与 MCP 依赖：

- `default = ["default-tls"]`：转发 `reqwest/default-tls`，开箱支持 HTTPS 大模型网关；
- `rustls-no-provider`：转发 `reqwest/rustls-no-provider`，支持下游通过 `default-features = false, features = ["rustls-no-provider"]` 自行注入 `CryptoProvider`（如 `ring`）；
- `--no-default-features`：零 TLS 轻量化构建，适用于纯本地 HTTP 或自定义 `Protocol` 场景（绝不触发 rustls provider panic）；
- `mcp`：按需启用 stdio MCP 客户端支持（`dep:rmcp`）。

```sh
cd rust
RUSTFLAGS="-D warnings" cargo test --no-default-features
RUSTFLAGS="-D warnings" cargo test --locked --all-targets
RUSTFLAGS="-D warnings" cargo test --all-features
python3 scripts/check-package.py
cargo clean   # 清理本项目 target/，保留 Cargo.lock
```

- `scripts/check-package.py`：在独立 `CARGO_TARGET_DIR` 执行 `cargo package --locked`，校验 `.crate` 白名单与全部 8 份提示词资产，并在源码外分别以默认特性与 `serde_json/preserve_order` 特性构建独立 consumer crate（含全部 7 项编译期负向冻结断言）。

---

## 快速上手

```rust
use serde_json::json;
use solaris_agent::{
    create_agent_server, define_profile, define_tool, AgentServerOptions, CreateSessionOptions,
    ProfileOptions, ToolOptions,
};
use std::sync::Arc;
use std::time::Duration;

#[tokio::main]
async fn main() -> solaris_agent::Result<()> {
    let lookup_status = define_tool(
        ToolOptions::new(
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
        ),
    )?;

    let profile = define_profile(
        ProfileOptions::new("ops-assistant", "你是一位严谨的运维助手，先核实状态再给结论。", "openai/gpt-4o")
            .with_allowed_models(["openai/gpt-4o"])
            .with_tools(["lookup_status"]),
    )?;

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
    let session = server.create_session(CreateSessionOptions::new("ops-assistant")).await?;

    let main_conv = session.conversations().get("main")?;
    main_conv.submit("检查支付网关当前健康状态", None).await?;
    session.when_idle(Some(Duration::from_secs(30))).await?;

    // close() 仅释放进程内资源句柄，持久化会话可随时 open_session() 重开
    session.close().await?;
    server.close().await?;
    Ok(())
}
```

---

## 公开 API 分组（`solaris_agent::*`）

`lib.rs` 仅公开 `definitions`、`errors`、`llm`、`server`、`session`、`util` 六个模块与根重导出；内部层 `records`、`storage`、`surface`、`runtime`、`observation` 均为 crate 私有：

| 能力分组 | 核心公开导出 | 职责边界 |
|---|---|---|
| **声明、技能解析与加载器** | `define_profile`、`define_tool`、`define_mcp_tools`、`parse_skill_markdown`、`parse_skill_dir`、`discover_skills`、`SkillLoader`、`ProfileOptions`、`ProfileLimits`、`ModelRetryOptions`、`REASONING_EFFORTS`、`resolve_single_tool_output_limit`、`resolve_tool_output_limit`、`DelegationOptions`（`max_open_children` / `allow_configure`）、`EffortOverride` / `MaxOutputTokensOverride`（`Unspecified` / `Clear` / `Set`）、`MetadataOverride`、`ConversationConfigurePatch`、`SpawnResolveContext` / `SpawnResolution` / `ResolveSpawnFn`、`CompletionPolicy`、`TaskBoardConfig`、`ToolSchedulingOptions`、`ContextOptions` / `CompactionOptions`、`HumanInteractionOptions`、`SESSION_SCHEMA_VERSION` | 独立 `agentskills.io` 解析发现与进程内实时 `SkillLoader`；声明统一 `Profile`、三态配置补丁、本机工具与可选 MCP 源，装配期冻结校验 |
| **服务与会话** | `create_agent_server`、`AgentServer`（`profiles()` / `is_closed()` / `model_defaults()` / `update_surface()` / `create_session()` / `open_session()` / `fork_session()` / `delete_session()` / `list_session_summaries()` / `inspect_session()`）、`AgentServerOptions`、`ModelDefaultsSnapshot`、`BindingFallbackPolicy`、`StorageOptions`、`Session`（`resume()` / `resume_all()` / `post_to_inbox()` / `when_idle()` / `update_metadata()` / `update_limits()` / `set_overrides()` / `usage_query()` / `branches()` / `turns()` / `messages_page()` / `message_summaries()` / `tool_facts*()` / `artifact_source()` / `read_artifact()` / `watch()`）、`SessionInspector`、`PostToInboxOptions`、`CompactOptions`、`WatchStream` | 不可变 `HostSurfaceSnapshot`、O(1) 缓存 `model_defaults()`、升序隔离 `profiles()`、开放式 `binding_fallback`、声明式双粒度排他锁、非阻塞取消安全会话生命周期、无锁只读检视、`usage-statistics@1.0.0` 及全部编译期 `Send` 异步控制面 |
| **多对话与旁路** | `ConversationRegistry`（`terminate()` / `configure()` / `create()` / `reparent()`）、`ConversationHandle`（统一 5 动词 `submit`/`steer`/`steer_message`/`interrupt`/`directive`/`cancel` + `post_to_inbox()` + `configure()` + `when_idle()` + `terminate()`，无 `close()`）、`CreateConversationOptions`、`SidebandOptions`、`ProbeOptions`、`SidebandCommit`、`RuntimeEventSpec`、`RUNTIME_EVENT_KINDS`、`PERSISTENT_RUNTIME_EVENT_KINDS`、`TRANSIENT_RUNTIME_EVENT_KINDS`、`is_reserved_tool_name` | 对话树管理与四动词生命周期、结构化 `configure()` 回执、8 个内置协作工具（`conversation_{spawn, configure, cancel, terminate, observe, ask, delegate, send}`）与解耦委派专属轮、双模式 `sideband`/`probe` 及 `SidebandCommit::record_event` |
| **人机交互** | `InteractionChannel`、`InteractionSubscription`、`InteractionCallbackFn` | 持久化非破坏性 `ask_user` / `tool_approval` 待决队列、可重放订阅、`resolve()` 幂等与 409 冲突保护 |
| **协议、错误与工具** | `Protocol`、`DefaultProtocol`、`ProxyConfig`、`CustomProxyConfig`、`ModelStream`、`Error`、`Result`、`Clock`、`Timer`、`use_clock`、`util::base64`、`McpConnection`（`mcp` feature） | 内置三协议解耦流解码、协议感知 L2 `llm::estimate`、可选 HTTP(S) 代理与可注入 `Protocol` 替身、`0 unsafe` 传输诊断与可控时钟 |

---

## 并发、锁与 6 层无环架构约束

1. **严格 6 层无环 DAG 与 Crate 私有边界**：全 crate 遵循 `L0 (errors, util) ← L1 (definitions, records) ← L2 (storage, llm) ← L3 (surface) ← L4 (runtime) ← L5 (observation ← session ← server)`，实现 `0` 向上依赖、`0` 顶层 SCC、`0` 模块内部 SCC、`0` `Arc` 循环引用；L2 `llm/` 严守 `projection -> {chat_completions, openai_responses, anthropic_messages} -> estimate` 零反向依赖且全目录 **`0 unsafe`**；L3 `surface/` 零 `crate::storage` 依赖；校准策略完全归位 L4 `runtime/context/selection.rs`。
2. **短锁状态转换 + 锁外异步与阻塞 I/O**：`SessionState` 由同步 `std::sync::Mutex` 保护，绝不跨 `.await` 持锁；`open_session`/`fork_session`/`delete_session`/`inspect_session`/`list_session_summaries` 与 `SkillLoader` 监听扫描全部卸载至 `tokio::task::spawn_blocking` 并配有取消安全 RAII 守卫（`PendingOpenGuard`、`ForkReaderGuard`、`SidebandInFlightGuard`、`CompactionFinishGuard`）；全局严守 `Session.state -> Session.drivers -> Driver.state`、`Session.state -> wait_graph` 与 `update_mutex -> lifecycle -> 升序 Session.state -> surface.write()` 无环锁序。
3. **规范 JSON 与 `serde_json/preserve_order` 免疫**：L0 `util/json.rs` 提供递归按键排序规范序列化，使下游启用 `serde_json/preserve_order` 时摘要、指纹与 CAS 附件哈希完全按位一致。
4. **锁文件与零磁盘技能副本**：卷锁或会话锁（默认 `.lock`）由 `VolumeLock` 托管，宿主切勿直接操作；技能全部纯内存承载，单会话目录 100% 自包含；`inspect_session` 与 `list_session_summaries` 100% 无锁只读。

---

## 模块目录导航

- [src/](src/README.md)：6 层无环核心源码树，包含 L0 [util/](src/util/README.md)、L1 [definitions/](src/definitions/README.md) / [records/](src/records/README.md)、L2 [storage/](src/storage/README.md) / [llm/](src/llm/README.md)、L3 [surface/](src/surface/README.md)、L4 [runtime/](src/runtime/README.md)、L5 [observation/](src/observation/README.md) / [session/](src/session/README.md) / [server/](src/server/README.md)。
- [openspec/](openspec/README.md)：Rust 原生运行时规格与语言实施约束。
- [tests/](tests/README.md)：Layers 1–5 + 全版本集成测试、编译期 `Send` 守卫、对抗回归与真实 OS `SIGKILL` 崩溃恢复测试。
- [examples/](examples/README.md)：不随 crate 分发的最小 HTTP/SSE 参考交付层。
- [scripts/](scripts/README.md)：源码外 `.crate` 打包、双模式消费与编译期负向冻结验证脚本。

---

## 版本升级与许可证

- **`0.20.0` → `1.0.0`**：零破坏性变更，100% 延续 `0.20.0` 冻结公开 API、Schema v7、`INDEX_VERSION = 9` 与 `implementationHash` v7（既有 `0.19.0` / `0.20.0` v7 会话卷直接平滑打开）。自 `1.0.0` 起进入稳定主版本向后兼容承诺；完整历史变更与 `0.x` 升级指南见根 [CHANGELOG.md](../CHANGELOG.md)。
- **许可证**：Proprietary / All rights reserved，详见 [LICENSE](LICENSE)。
