# `scripts/` — Rust Crate 打包产物与独立消费检查

本目录存放发布前的 `.crate` 产物自检脚本，用于在**脱离仓库源码树的独立临时目录**中解压并消费 `cargo package` 生成的实际分发归档，验证 `solaris-agent` Rust crate 的文件白名单、内嵌提示词资产、Cargo 元数据完整性与外部消费闭环。本目录不随 crate 分发（`Cargo.toml` 的 `include` 白名单不包含 `scripts/`）。

## 运行方式

需确保 `cargo` 与 `python3`（仅使用标准库）在 `PATH` 中可用：

```sh
python3 rust/scripts/check-package.py
```

脚本全程在 `tempfile.mkdtemp()` 创建的临时目录中工作，不污染仓库内的 `rust/target/` 或 `Cargo.lock`，并在退出前自动清理临时构建产物。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [check-package.py](check-package.py) | 执行 4 项打包验收：(1) 在独立临时 `CARGO_TARGET_DIR` 中运行 `cargo package --locked --allow-dirty`；(2) 核验 `.crate` 仅含 `Cargo.toml` 白名单条目、包含全部 8 份 `src/runtime/prompts/**.md` 资产、`src/llm/{projection,proxy,sse,usage,wire}.rs`、`src/definitions/skill.rs`、`src/records/{delegation,runtime_event,summary}.rs`、`src/runtime/collaboration/delegate.rs`、`src/surface/{binding_fallback,skill_loader,skill_parser,snapshot}.rs`、`src/storage/layout.rs`、`tests/v0_{6..19}_*.rs` 且 `LICENSE` 与源码一致；(3) 核验 `cargo metadata --offline` 发布元数据；(4) 在独立目录分别于默认特性与 `serde_json/preserve_order` 特性下构建 consumer crate，仅通过 `solaris_agent` 根导出跑通 Layers 1–5 + v0.6.0–v0.19.0（含 v0.19.0 `SESSION_SCHEMA_VERSION == 7`、`RUNTIME_EVENT_KINDS`/`PERSISTENT_RUNTIME_EVENT_KINDS`/`TRANSIENT_RUNTIME_EVENT_KINDS`、`RuntimeEventSpec`、`is_reserved_tool_name`、`ConversationHandle::when_idle`、`UsageQuery` 与 `usage_query()` 返回 `usage-statistics@0.4.0` 冒烟、Pillar 4 代次缓存 `Arc<ModelDefaultsSnapshot>` `server.model_defaults()`/`ProfileModelDefaults.fallback_effort`（JSON `fallbackEffort`）/`ModelCapabilitySummary` 与开放式 `BindingFallbackPolicy`/`BindingFallbackDecision`/`BindingFallbackContext`/`BindingFallbackReason`/`BindingFallbackPhase`、v0.18.0 `EffortOverride`/`MaxOutputTokensOverride`/`ConversationConfigurePatch`/`configure()`/`CompactOptions`、v0.15.0 动态输出限幅、多协议 Provider 覆写、`ModelRetryOptions`、`ProxyConfig`/`DefaultProtocol`、`SkillLoader`、`Session::update_metadata`、`branches()`/`turns_in_branch()`/`tool_facts_in_branch()`/`artifact_source()`/`read_artifact()`、Watch 事件、`tokio::spawn` `Session::resume` `Send` 验证及 `SessionInspector` 完整只读轨迹闭环） |
| `README.md` | 本目录打包验证流程与脚本说明 |
