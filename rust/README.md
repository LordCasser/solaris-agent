# Solaris Agent for Rust

English | [简体中文](README.zh-CN.md)

`solaris-agent` (`2.0.1`, Edition 2024, MSRV `1.89`) is the native Rust asynchronous in-process SDK for the **Solaris Agent** runtime substrate. It runs on `tokio` multi-threaded executors, enforces compile-time `Send` bounds on all public `async fn` APIs, and keeps `src/llm/` completely `unsafe`-free (`0 unsafe`).

Host applications declare their own model catalog, domain tools, `Agent Skills`, and `Profile` policies through `solaris_agent::*`, then assemble any agent pattern (single-shot structured workers, interactive assistants, autonomous coding terminals, deterministic multi-stage pipelines, multi-specialist swarms, event-driven daemons, or human-in-the-loop approval flows) without embedding a web server or IAM layer. See the [root README](../README.md) for architecture diagrams and domain fit, the [Kernel Reference Manual (v1.0.0)](../docs/manual/README.md) for layer-by-layer usage, [root OpenSpec](../openspec/README.md) for cross-language contracts, and [rust/openspec/](openspec/README.md) for Rust-specific implementation rules.

---

**Deferred discovery (`tool-conversations@1.3.0`).** In `auto` mode the model sees a bounded list of eligible deferred tools (with 256-byte single-line description summaries) or greedy group counts within 6,144 UTF-8 bytes; `always` mode keeps constant guidance. `search_tools` exposes a flat provider-compatible object schema: keyword queries return a ranked page with `totalMatched`, while `search_tools({names: [...]})` or an exact canonical / unique short name admits schemas for the next request. `search_skills` shares the same ranking and `load_skill` still reads the body. See the [discovery change](../openspec/changes/archive/2026-12-12-separate-discovery-and-admission/proposal.md).

## Installation, Feature Flags & Verification

```sh
cargo add solaris-agent
# Or enable optional stdio MCP support:
cargo add solaris-agent --features mcp
```

`Cargo.toml` uses composable features so TLS and MCP dependencies remain opt-in:

- `default = ["default-tls"]`: forwards `reqwest/default-tls` for HTTPS model gateways.
- `rustls-no-provider`: forwards `reqwest/rustls-no-provider` so downstream crates can supply their own `CryptoProvider` (such as `ring`) via `default-features = false, features = ["rustls-no-provider"]`.
- `--no-default-features`: zero-TLS lightweight build for local HTTP gateways or custom `Protocol` implementations (never panics on missing rustls provider).
- `mcp`: enables stdio MCP client support (`dep:rmcp`).

```sh
cd rust
RUSTFLAGS="-D warnings" cargo test --no-default-features
RUSTFLAGS="-D warnings" cargo test --locked --all-targets
RUSTFLAGS="-D warnings" cargo test --all-features
python3 scripts/check-package.py
cargo clean   # clean local target/ while preserving Cargo.lock
```

- `scripts/check-package.py`: runs `cargo package --locked` in an isolated `CARGO_TARGET_DIR`, verifies the `.crate` whitelist and all 8 prompt assets, compiles the Rust Quickstart blocks extracted from both `README.md` (inside `.crate`) and `README.zh-CN.md`, and compiles out-of-tree consumer crates under both default features and `serde_json/preserve_order` (including 9 compile-time negative freeze assertions).

---

## Quickstart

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
        "Check health status of a target service",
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
        "Verify service health before summarizing findings.",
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
    main_conv
        .submit("Check the payment gateway health", None)
        .await?;
    session.when_idle(Some(Duration::from_secs(30))).await?;

    // close() releases in-process handles; persisted sessions remain openable via open_session()
    session.close().await;
    server.close().await;
    Ok(())
}
```

---

## Public API Groups (`solaris_agent::*`)

`lib.rs` exposes six public modules (`definitions`, `errors`, `llm`, `server`, `session`, `util`) plus curated root re-exports; internal layers (`records`, `storage`, `surface`, `runtime`, `observation`) are crate-private:

| Area | Key Public Exports | Responsibilities |
| --- | --- | --- |
| **Declarations & Skills** | `define_profile`, `define_tool`, `define_mcp_tools`, `parse_skill_markdown`, `parse_skill_dir`, `discover_skills`, `SkillLoader`, `ProfileOptions`, `ProfileLimits`, `ModelRetryOptions`, `REASONING_EFFORTS`, `resolve_single_tool_output_limit`, `resolve_tool_output_limit`, `DelegationOptions` (`max_open_children`, `allow_configure`), `EffortOverride` / `MaxOutputTokensOverride` (`Unspecified` / `Clear` / `Set`), `MetadataOverride`, `ConversationConfigurePatch`, `SpawnResolveContext` / `SpawnResolution` / `ResolveSpawnFn`, `CompletionPolicy`, `TaskBoardConfig`, `ToolSchedulingOptions`, `ContextOptions` / `CompactionOptions` / `RecallOptions` + 5 Recall constants (`DEFAULT_RECALL_*`, `MIN_RECALL_MAX_PAGE_BYTES`, `MAX_RECALL_*`), `HumanInteractionOptions`, `SESSION_SCHEMA_VERSION` (`8`) | `agentskills.io` parsing/discovery and in-memory `SkillLoader`; unified `Profile`, tri-state config patches (`Unspecified` / `Clear` / `Set`), bounded `RecallOptions`, native tools, and optional MCP sources validated at assembly time. |
| **Server & Session** | `create_agent_server`, `AgentServer` (`profiles`, `is_closed`, `model_defaults`, `update_surface`, `create_session`, `open_session`, `fork_session`, `delete_session`, `list_session_summaries`, `inspect_session`), `AgentServerOptions` (`.watch` / `with_watch`, `.model_error_policy` / `with_model_error_policy`), `ModelErrorPolicy`, `ModelErrorPolicyFn`, `ModelErrorContext`, `ModelErrorSnapshot`, `ModelErrorDecision`, `DefaultModelErrorDecision`, `ModelErrorPurpose` (`Turn` / `Sideband` / `Probe` / `Compaction`), `ModelProtocol`, `WatchServerOptions`, `WatchOptions`, `WATCH_EVENT_TYPES`, `DEFAULT_WATCH_QUEUE_*` / `MIN_WATCH_QUEUE_*` / `MAX_CONFIGURED_WATCH_QUEUE_*`, `MAX_PARTIAL_OUTPUT_TEXT_BYTES`, `MAX_PARTIAL_OUTPUT_REASONING_BYTES`, `MAX_PARTIAL_OUTPUT_BLOCKS`, `PartialOutputBlock`, `TurnPartialOutput`, `ModelDefaultsSnapshot`, `BindingFallbackPolicy`, `StorageOptions`, `Session` (`resume`, `resume_all`, `post_to_inbox`, `when_idle`, `update_metadata`, `update_limits`, `set_overrides`, `usage_query`, `branches`, `turns`, `messages_page`, `message_summaries`, `tool_facts*`, `artifact_source`, `read_artifact`, `watch`, `watch_with`), `SessionInspector`, `PostToInboxOptions`, `CompactOptions`, `WatchStream` | Immutable `HostSurfaceSnapshot`, `O(1)` cached `model_defaults()`, sorted isolated `profiles()`, open `binding_fallback`, runtime-only synchronous `model_error_policy` with `catch_unwind` isolation across all 4 sampling purposes, Schema v8 unified `CompactionView` + projection-time `<unit_spine>` + 3-mode pure-local deterministic `recall_context` (zero LLM calls), bounded display-only cancelled-turn `TurnPartialOutput` (`session-service@2.0.0`), dual-scope exclusive locks, non-blocking cancellation-safe lifecycle, lock-free inspection, `usage-statistics@2.0.0`, canonical 19-type `WatchStream` filtering + opt-in lossless causal-barrier `delta` coalescing + two-level bounded watch queue config, and `Send`-checked async control APIs. |
| **Multi-Conversation & Sideband** | `ConversationRegistry` (`terminate`, `configure`, `create`, `reparent`), `ConversationHandle` (`submit`, `steer`, `steer_message`, `interrupt`, `directive`, `cancel`, `watch`, `watch_with`, `post_to_inbox`, `configure`, `when_idle`, `terminate`; no `close()`), `CreateConversationOptions`, `SidebandOptions`, `ProbeOptions`, `SidebandCommit`, `RuntimeEventSpec`, `RUNTIME_EVENT_KINDS`, `PERSISTENT_RUNTIME_EVENT_KINDS`, `TRANSIENT_RUNTIME_EVENT_KINDS`, `is_reserved_tool_name` | Conversation tree & four-verb lifecycle, scoped `watch`/`watch_with`, structured `configure()` receipts, 8 built-in collaboration tools (`conversation_{spawn, configure, cancel, terminate, observe, ask, delegate, send}`) with decoupled `delegation:<callRef>` waits, dual-mode `sideband`/`probe`, and `SidebandCommit::record_event`. |
| **Human Interaction** | `InteractionChannel`, `InteractionSubscription`, `InteractionCallbackFn` | Durable non-destructive `ask_user` / `tool_approval` queue, replayable subscriptions, idempotent `resolve()` with `409` conflict guard. |
| **Protocol, Errors & Util** | `Protocol`, `DefaultProtocol`, `ProxyConfig`, `CustomProxyConfig`, `ModelStream`, `Error`, `UpstreamRawError`, `Result`, `Clock`, `Timer`, `use_clock`, `util::base64`, `McpConnection` (`mcp` feature) | Three decoupled native streaming protocols, protocol-aware L2 `llm::estimate`, optional HTTP(S) proxy, injectable `Protocol` trait, `0 unsafe` transport diagnostics, bounded in-memory `UpstreamRawError` passthrough (`Error::raw`), SSE `provider_protocol_error` retry classification, and controllable clock. |

---

## Concurrency, Locking & Six-Layer Acyclic Architecture

- **Strict 6-layer DAG & crate-private boundaries**: `L0 (errors, util) <- L1 (definitions, records) <- L2 (storage, llm) <- L3 (surface) <- L4 (runtime) <- L5 (observation <- session <- server)` maintains `0` upward imports, `0` top-level or intra-module SCCs, and `0` `Arc` reference cycles. L2 `llm/` enforces `projection -> {chat_completions, openai_responses, anthropic_messages} -> estimate` with `0 unsafe`; L3 `surface/` has zero `crate::storage` imports; calibration policies live solely in L4 `runtime/context/selection.rs`.
- **Short synchronous locks & offloaded blocking I/O**: `SessionState` uses synchronous `std::sync::Mutex` and is never held across `.await`. Blocking file I/O (`open_session`, `fork_session`, `delete_session`, `inspect_session`, `list_session_summaries`, `SkillLoader` polling) runs on `tokio::task::spawn_blocking` with cancellation-safe RAII guards (`PendingOpenGuard`, `ForkReaderGuard`, `SidebandInFlightGuard`, `CompactionFinishGuard`) and strict lock ordering (`Session.state -> Session.drivers -> Driver.state`, `Session.state -> wait_graph`, `update_mutex -> lifecycle -> ascending Session.state -> surface.write()`).
- **Canonical JSON under `serde_json/preserve_order`**: L0 `util/json.rs` sorts keys recursively so digests, binding fingerprints, and CAS hashes remain bit-identical even when downstream crates enable `serde_json/preserve_order`.
- **Managed locks & self-contained session dirs**: `VolumeLock` owns `.lock` files (do not touch directly); skills remain purely in-memory; `inspect_session` and `list_session_summaries` are lock-free read-only operations.

---

## Directory Map

- [src/](src/README.md): 6-layer acyclic core (`util/`, `definitions/`, `records/`, `storage/`, `llm/`, `surface/`, `runtime/`, `observation/`, `session/`, `server/`).
- [openspec/](openspec/README.md): Rust native runtime spec and implementation constraints.
- [tests/](tests/README.md): Layers 1-5 integration suites, compile-time `Send` guards, adversarial regressions, and real OS `SIGKILL` crash-recovery tests.
- [examples/](examples/README.md): Minimal HTTP/SSE reference delivery layer (excluded from `.crate`).
- [scripts/](scripts/README.md): Out-of-tree `.crate` packaging, dual-mode consumption, and compile-time negative freeze verification scripts.

---

## Versioning & License

- **Version**: `2.0.1` (SemVer compatibility policy and release history live in [root README](../README.md#versioning-and-compatibility) and [CHANGELOG.md](../CHANGELOG.md)).
- **License**: Apache License 2.0. See [LICENSE](LICENSE).
