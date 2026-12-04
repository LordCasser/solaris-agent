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
| [check-package.py](check-package.py) | 执行 4 项打包验收：(1) 在独立临时 `CARGO_TARGET_DIR` 中运行 `cargo package --locked --allow-dirty`；(2) 核验 `.crate` 仅含 `Cargo.toml` 白名单条目、包含全部 8 份 `src/runtime/prompts/**.md` 资产、`src/llm/{projection,proxy,sse,usage,wire}.rs`、`src/definitions/skill.rs`、`src/surface/{skill_loader,skill_parser,snapshot}.rs`、`src/storage/layout.rs`、`tests/v0_{6..18}_*.rs` 且 `LICENSE` 与源码一致；(3) 核验 `cargo metadata --offline` 发布元数据；(4) 在独立目录分别于默认特性与 `serde_json/preserve_order` 特性下构建 consumer crate，仅通过 `solaris_agent` 根导出跑通 Layers 1–5 + v0.6.0–v0.18.0（含 v0.18.0 `EffortOverride`/`MaxOutputTokensOverride`/`ConversationConfigurePatch`/`conversations().configure()`/`handle.configure()`/`DelegationOptions.allow_configure`/`CompactOptions`/`CompactionOptions` 冒烟、v0.15.0 动态输出限幅常量与 `resolve_single_tool_output_limit`/`resolve_tool_output_limit`/`SKILL_INLINE_RECEIPT_BYTES`/`ContextOptions` 校验与规范 `update_surface`、多协议 Provider 每模型覆写与大小写无关 `update_surface` 冒烟、`ModelRetryOptions`、`ProxyConfig`/`CustomProxyConfig`/`DefaultProtocol::{new, from_env_proxy, with_proxy}` 及 `400 invalid-proxy` 校验、`SkillLoader` + `AgentServerOptions::with_skill_loader`、`Session::update_metadata`、`branches()`/`turns_in_branch()`/`tool_facts_in_branch()`/`tool_facts_with_options(include_arguments: true)`/`artifact_source()`/`read_artifact()` + `ArtifactSlice.source`、第 16–18 类 `usage`/`attempt_retry`/`conversation_binding` Watch 事件、`tokio::spawn` `Session::resume` `Send` 验证及 `SessionInspector` 完整只读轨迹闭环） |
| `README.md` | 本目录打包验证流程与脚本说明 |
