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
| [check-package.py](check-package.py) | 执行 6 项打包验收：(1) 在独立临时 `CARGO_TARGET_DIR` 中运行 `cargo package --locked --allow-dirty`；(2) 核验 `.crate` 仅含 `Cargo.toml` 白名单条目、包含全部 8 份 `src/runtime/prompts/**.md` 资产、全部拆分模块（`src/llm/estimate.rs`、`src/storage/journal/{meta_index,queries}.rs`、`src/runtime/collaboration/{configure,settlement}.rs`、`src/runtime/execution/recovery/{mod,hitl,phase1,phase2,interactions}.rs`、`src/observation/indexed/{mod,types,messages,tool_facts,artifacts}.rs`、`src/session/registry/{mod,spawn,delegate,configure}.rs`、`src/session/directive/{resume,stop,terminate_subtree,drain}.rs`、`src/server/{options,readonly}.rs`）与 `tests/v0_{6..20}_*.rs`/`tests/v1_*.rs`/`tests/v2_0_0_recall_spine_and_pagination.rs` 且 `LICENSE` 与源码一致；(3) 核验 `cargo metadata --offline` 发布元数据；(4) 在独立目录分别于默认特性与 `serde_json/preserve_order` 特性下构建 consumer crate，仅通过 `solaris_agent` 根导出跑通 Layers 1–5 + v2.0.0 公开面（含 `SESSION_SCHEMA_VERSION == 8`、`RecallOptions` + 5 项 Recall 常量、`terminate()`、`post_to_inbox()`/`PostToInboxOptions`、`resume_all()`、`max_open_children`、`EffortOverride::Unspecified`/`MaxOutputTokensOverride::Unspecified`、`ConversationHandle` 5 动词、`REASONING_EFFORTS`、`AgentServer::{profiles, is_closed}` 与全部异步方法 `Send` 断言）；(5) 提取 `.crate` 内 `README.md` 与 `rust/README.zh-CN.md` 的全部 ```` ```rust ```` 快速上手代码块并在独立 consumer crate 中以 `RUSTFLAGS="-D warnings" cargo check --example` 实际编译验证；(6) 9 项编译期负向冻结检查：断言 `ConversationHandle::close()`、`ConversationRegistry::close()`、`Session::post_event()`、`solaris_agent::PostEventOptions`、`DelegationOptions::with_max_active_children()`、`EffortOverride::Inherit`、`MaxOutputTokensOverride::Inherit`、`ContextOptions.recall_synthesis` 与 `ModelErrorPurpose::Recall` 全部无法通过编译（零遗留别名） |
| `README.md` | 本目录打包验证流程与脚本说明 |
